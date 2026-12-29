package redis

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-redis/redismock/v9"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache/cachekey"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/tools/errs"
)

// scriptRedis answers Eval with a function and records what is published.
type scriptRedis struct {
	redis.UniversalClient
	eval       func(call int, args []any) (any, error)
	calls      [][]any
	published  []string
	publishErr error
}

func (r *scriptRedis) Eval(ctx context.Context, _ string, _ []string, args ...any) *redis.Cmd {
	if len(args) == 1 {
		if list, ok := args[0].([]any); ok {
			args = list
		}
	}
	r.calls = append(r.calls, args)
	cmd := redis.NewCmd(ctx)
	val, err := r.eval(len(r.calls), args)
	cmd.SetVal(val)
	if err != nil {
		cmd.SetErr(err)
	}
	return cmd
}

func (r *scriptRedis) Publish(_ context.Context, channel string, message any) *redis.IntCmd {
	r.published = append(r.published, channel+" "+message.(string))
	return redis.NewIntResult(1, r.publishErr)
}

// ---- login tokens ----

var tokenTopic = &config.LocalCache{Auth: config.CacheConfig{Topic: "auth"}}

func TestCacheToken_ChangesAreStoredAndPublished(t *testing.T) {
	key := cachekey.GetTokenKey("alice", 1)
	published := fmt.Sprintf(`[%q]`, key)
	for name, tt := range map[string]struct {
		expect func(redismock.ClientMock)
		call   func(cache.TokenModel) error
	}{
		"set flag": {func(m redismock.ClientMock) { m.ExpectHSet(key, "t1", 2).SetVal(1) },
			func(c cache.TokenModel) error { return c.SetTokenFlag(cacheCtx, "alice", 1, "t1", 2) }},
		"set flag with expiry": {func(m redismock.ClientMock) {
			m.ExpectHSet(key, "t1", 0).SetVal(1)
			m.ExpectExpire(key, 90*24*time.Hour).SetVal(true)
		}, func(c cache.TokenModel) error { return c.SetTokenFlagEx(cacheCtx, "alice", 1, "t1", 0) }},
		"set all": {func(m redismock.ClientMock) { m.ExpectHSet(key, map[string]any{"t1": 0}).SetVal(1) },
			func(c cache.TokenModel) error {
				return c.SetTokenMapByUidPid(cacheCtx, "alice", 1, map[string]int{"t1": 0})
			}},
		"set several users": {func(m redismock.ClientMock) { m.ExpectHSet(key, map[string]any{"t1": 2}).SetVal(1) },
			func(c cache.TokenModel) error {
				return c.BatchSetTokenMapByUidPid(cacheCtx, map[string]map[string]any{key: {"t1": 2}})
			}},
		"delete": {func(m redismock.ClientMock) { m.ExpectHDel(key, "t1", "t2").SetVal(2) },
			func(c cache.TokenModel) error {
				return c.DeleteTokenByUidPid(cacheCtx, "alice", 1, []string{"t1", "t2"})
			}},
		"delete by platform": {func(m redismock.ClientMock) { m.ExpectHDel(key, "t1").SetVal(1) },
			func(c cache.TokenModel) error {
				return c.DeleteTokenByTokenMap(cacheCtx, "alice", map[int][]string{1: {"t1"}})
			}},
		"replace by a temporary one": {func(m redismock.ClientMock) {
			m.ExpectSet(cachekey.GetTemporaryTokenKey("alice", 1, "t1"), "", 5*time.Minute).SetVal("OK")
			m.ExpectHDel(key, "t1").SetVal(1)
		}, func(c cache.TokenModel) error {
			return c.DeleteAndSetTemporary(cacheCtx, "alice", 1, []string{"t1"})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			rdb, mock := redismock.NewClientMock()
			tt.expect(mock)
			mock.ExpectPublish("auth", published).SetVal(1)
			require.NoError(t, tt.call(NewTokenCacheModel(rdb, tokenTopic, 90)))
			require.NoError(t, mock.ExpectationsWereMet())

			rdb, mock = redismock.NewClientMock()
			tt.expect(mock)
			require.NoError(t, tt.call(NewTokenCacheModel(rdb, nil, 90)), "nothing is published without a local cache")
			require.NoError(t, mock.ExpectationsWereMet())

			rdb, _ = redismock.NewClientMock() // refuses every command
			require.Error(t, tt.call(NewTokenCacheModel(rdb, tokenTopic, 90)))
		})
	}
}

func TestCacheToken_Reads(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	c := NewTokenCacheModel(rdb, nil, 1)
	key := cachekey.GetTokenKey("alice", 1)
	mock.ExpectHGetAll(key).SetVal(map[string]string{"t1": "0", "t2": "2"})
	got, err := c.GetTokensWithoutError(cacheCtx, "alice", 1)
	require.NoError(t, err)
	require.Equal(t, map[string]int{"t1": 0, "t2": 2}, got)
	mock.ExpectHGetAll(key).SetVal(map[string]string{})
	got, err = c.GetTokensWithoutError(cacheCtx, "alice", 1)
	require.NoError(t, err)
	require.Empty(t, got)
	mock.ExpectHGetAll(key).SetVal(map[string]string{"t1": "x"})
	_, err = c.GetTokensWithoutError(cacheCtx, "alice", 1)
	require.Error(t, err)
	mock.ExpectHGetAll(key).SetErr(errCacheTest)
	_, err = c.GetTokensWithoutError(cacheCtx, "alice", 1)
	require.ErrorIs(t, err, errCacheTest)

	temp := cachekey.GetTemporaryTokenKey("alice", 1, "t1")
	mock.ExpectGet(temp).SetVal("")
	require.NoError(t, c.HasTemporaryToken(cacheCtx, "alice", 1, "t1"))
	mock.ExpectGet(temp).RedisNil()
	require.ErrorIs(t, c.HasTemporaryToken(cacheCtx, "alice", 1, "t1"), redis.Nil)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCacheToken_AllPlatforms(t *testing.T) {
	keys := cachekey.GetAllPlatformTokenKey("alice")
	for _, value := range []string{"0", "broken"} {
		rdb, mock := redismock.NewClientMock()
		for i, key := range keys {
			tokens := map[string]string{}
			if i == 1 {
				tokens["t"] = value
			}
			mock.ExpectHGetAll(key).SetVal(tokens)
		}
		got, err := NewTokenCacheModel(rdb, nil, 1).GetAllTokensWithoutError(cacheCtx, "alice")
		if value == "broken" {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Len(t, got, len(keys))
		require.Equal(t, map[string]int{"t": 0}, got[cachekey.GetPlatformIDByTokenKey(keys[1])])
		require.Empty(t, got[cachekey.GetPlatformIDByTokenKey(keys[0])])
	}
	rdb, _ := redismock.NewClientMock()
	_, err := NewTokenCacheModel(rdb, nil, 1).GetAllTokensWithoutError(cacheCtx, "alice")
	require.Error(t, err)
}

// ---- push tokens and badges ----

func TestCacheThird(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	c := NewThirdCache(rdb)
	fcm, badge := cachekey.GetFcmAccountTokenKey("alice", 2), cachekey.GetUserBadgeUnreadCountSumKey("alice")

	mock.ExpectSet(fcm, "device", 100*time.Second).SetVal("OK")
	require.NoError(t, c.SetFcmToken(cacheCtx, "alice", 2, "device", 100))
	mock.ExpectGet(fcm).SetVal("device")
	token, err := c.GetFcmToken(cacheCtx, "alice", 2)
	require.NoError(t, err)
	require.Equal(t, "device", token)
	mock.ExpectGet(fcm).RedisNil()
	_, err = c.GetFcmToken(cacheCtx, "alice", 2)
	require.ErrorIs(t, err, redis.Nil)
	mock.ExpectDel(fcm).SetVal(1)
	require.NoError(t, c.DelFcmToken(cacheCtx, "alice", 2))

	mock.ExpectIncr(badge).SetVal(4)
	n, err := c.IncrUserBadgeUnreadCountSum(cacheCtx, "alice")
	require.NoError(t, err)
	require.Equal(t, 4, n)
	mock.ExpectSet(badge, 0, 0).SetVal("OK")
	require.NoError(t, c.SetUserBadgeUnreadCountSum(cacheCtx, "alice", 0))
	mock.ExpectGet(badge).SetVal("7")
	n, err = c.GetUserBadgeUnreadCountSum(cacheCtx, "alice")
	require.NoError(t, err)
	require.Equal(t, 7, n)

	for key, set := range map[string]func(context.Context, string, int64) error{cachekey.GetGetuiTokenKey(): c.SetGetuiToken, cachekey.GetGetuiTaskIDKey(): c.SetGetuiTaskID} {
		mock.ExpectSet(key, "v", 5*time.Second).SetVal("OK")
		require.NoError(t, set(cacheCtx, "v", 5))
	}
	for key, get := range map[string]func(context.Context) (string, error){cachekey.GetGetuiTokenKey(): c.GetGetuiToken, cachekey.GetGetuiTaskIDKey(): c.GetGetuiTaskID} {
		mock.ExpectGet(key).SetVal("v")
		v, err := get(cacheCtx)
		require.NoError(t, err)
		require.Equal(t, "v", v)
		mock.ExpectGet(key).RedisNil()
		_, err = get(cacheCtx)
		require.ErrorIs(t, err, redis.Nil)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCacheSendStatusAndMessageSeq(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	c := NewMsgCache(rdb, nil)
	key := cachekey.GetSendMsgKey("m1")
	mock.ExpectSet(key, int32(2), 24*time.Hour).SetVal("OK")
	require.NoError(t, c.SetSendMsgStatus(cacheCtx, "m1", 2))
	mock.ExpectGet(key).SetVal("2")
	status, err := c.GetSendMsgStatus(cacheCtx, "m1")
	require.NoError(t, err)
	require.EqualValues(t, 2, status)
	mock.ExpectGet(key).RedisNil()
	_, err = c.GetSendMsgStatus(cacheCtx, "m1")
	require.ErrorIs(t, err, redis.Nil)
	mock.ExpectGet(cachekey.GetMsgSeqKey("c", "m1")).SetVal("8")
	seq, err := c.GetMessageSeq(cacheCtx, "c", "m1")
	require.NoError(t, err)
	require.EqualValues(t, 8, seq)
	require.NoError(t, mock.ExpectationsWereMet())
}

// ---- online state ----

func TestCacheOnline_Get(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	mock.Regexp().ExpectZRangeByScore(cachekey.GetOnlineKey("alice"), &redis.ZRangeBy{Min: `^\d{10}$`, Max: `\+inf`}).SetVal([]string{"1", "5"})
	got, err := NewUserOnline(rdb).GetOnline(cacheCtx, "alice")
	require.NoError(t, err)
	require.Equal(t, []int32{1, 5}, got)
	mock.Regexp().ExpectZRangeByScore(cachekey.GetOnlineKey("alice"), &redis.ZRangeBy{Min: `.*`, Max: `.*`}).SetVal([]string{"x"})
	_, err = NewUserOnline(rdb).GetOnline(cacheCtx, "alice")
	require.Error(t, err)
	_, err = NewUserOnline(rdb).GetOnline(cacheCtx, "alice")
	require.Error(t, err)
}

func TestCacheOnline_Scan(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	key := cachekey.GetOnlineKey("alice")
	mock.ExpectScan(0, cachekey.OnlineKey+"*", 1000).SetVal([]string{key}, 33)
	mock.ExpectZRange(key, 0, -1).SetVal([]string{"2"})
	got, next, err := NewUserOnline(rdb).GetAllOnlineUsers(cacheCtx, 0)
	require.NoError(t, err)
	require.EqualValues(t, 33, next)
	require.Equal(t, map[string][]int32{"alice": {2}}, got)
	mock.ExpectScan(33, cachekey.OnlineKey+"*", 1000).SetVal([]string{key}, 0)
	mock.ExpectZRange(key, 0, -1).SetVal([]string{"x"})
	_, _, err = NewUserOnline(rdb).GetAllOnlineUsers(cacheCtx, 33)
	require.Error(t, err)
	mock.ExpectScan(0, cachekey.OnlineKey+"*", 1000).SetErr(errCacheTest)
	_, _, err = NewUserOnline(rdb).GetAllOnlineUsers(cacheCtx, 0)
	require.ErrorIs(t, err, errCacheTest)
}

func TestCacheOnline_SetPublishesChangesOnly(t *testing.T) {
	for _, tt := range []struct {
		name      string
		reply     []any
		published []string
	}{
		{"changed", []any{"1", "2", "1"}, []string{cachekey.OnlineChannel + " 1:2:alice"}},
		{"now offline", []any{"1"}, []string{cachekey.OnlineChannel + " alice"}},
		{"unchanged", []any{"0"}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rdb := &scriptRedis{eval: func(int, []any) (any, error) { return tt.reply, nil }}
			require.NoError(t, NewUserOnline(rdb).SetUserOnline(cacheCtx, "alice", []int32{1, 2}, []int32{5}))
			require.Equal(t, tt.published, rdb.published)
			args := rdb.calls[0]
			require.Equal(t, int32(cachekey.OnlineExpire/time.Second), args[0])
			require.EqualValues(t, cachekey.OnlineExpire/time.Second, args[2].(int64)-args[1].(int64))
			require.Equal(t, []any{int32(1), int32(5), int32(1), int32(2)}, args[3:], "number of offline platforms, offline, online")
		})
	}
	rdb := &scriptRedis{eval: func(int, []any) (any, error) { return nil, errCacheTest }}
	require.ErrorIs(t, NewUserOnline(rdb).SetUserOnline(cacheCtx, "alice", nil, nil), errCacheTest)
	rdb = &scriptRedis{eval: func(int, []any) (any, error) { return []any{}, nil }}
	require.Error(t, NewUserOnline(rdb).SetUserOnline(cacheCtx, "alice", nil, nil))
	rdb = &scriptRedis{publishErr: errCacheTest, eval: func(int, []any) (any, error) { return []any{"1", "1"}, nil }}
	require.ErrorIs(t, NewUserOnline(rdb).SetUserOnline(cacheCtx, "alice", []int32{1}, nil), errCacheTest)
}

// ---- seq allocation ----

// seqSource hands out seqs like the database: it returns the end before the allocation.
type seqSource struct {
	database.SeqConversation
	next  int64
	sizes []int64
	err   error
}

func (s *seqSource) Malloc(_ context.Context, _ string, size int64) (int64, error) {
	s.sizes = append(s.sizes, size)
	seq := s.next
	s.next += size
	return seq, s.err
}

func TestCacheSeqMalloc(t *testing.T) {
	const owner, mill = int64(77), int64(1700000000000)
	tests := []struct {
		name         string
		conversation string
		size         int64
		reply        []any // of the allocation script
		dbNext       int64
		want         int64
		dbSizes      []int64
		saved        []any // lock owner, current and last seq written back
	}{
		{"enough in the cache", "si_a_b", 3, []any{int64(0), int64(10), int64(50), mill}, 0, 10, nil, nil},
		{"read only", "si_a_b", 0, []any{int64(0), int64(10), int64(50), mill}, 0, 10, nil, nil},
		{"nothing cached, single chat", "si_a_b", 3, []any{int64(1), owner, mill}, 100, 100, []int64{53}, []any{owner, int64(103), int64(153)}},
		{"nothing cached, group", "sg_g", 3, []any{int64(1), owner, mill}, 100, 100, []int64{103}, []any{owner, int64(103), int64(203)}},
		{"nothing cached, read only", "si_a_b", 0, []any{int64(1), owner, mill}, 100, 100, []int64{0}, []any{owner, int64(100), int64(100)}},
		{"cache used up", "si_a_b", 5, []any{int64(3), int64(48), int64(50), owner, mill}, 50, 48, []int64{55}, []any{owner, int64(53), int64(105)}},
		{"cache is behind the database", "si_a_b", 5, []any{int64(3), int64(48), int64(50), owner, mill}, 90, 90, []int64{55}, []any{owner, int64(95), int64(145)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := &seqSource{next: tt.dbNext}
			rdb := &scriptRedis{eval: func(call int, _ []any) (any, error) {
				if call == 1 {
					return tt.reply, nil
				}
				return int64(0), nil
			}}
			got, err := NewSeqConversationCacheRedis(rdb, db).Malloc(cacheCtx, tt.conversation, tt.size)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.dbSizes, db.sizes)
			if tt.saved == nil {
				require.Len(t, rdb.calls, 1)
				return
			}
			require.Len(t, rdb.calls, 2)
			saved := rdb.calls[1]
			require.Equal(t, tt.saved, []any{saved[0], saved[2], saved[3]})
		})
	}
}

func TestCacheSeqMalloc_Failures(t *testing.T) {
	reply := func(val any, err error) *scriptRedis {
		return &scriptRedis{eval: func(int, []any) (any, error) { return val, err }}
	}
	for name, rdb := range map[string]*scriptRedis{
		"redis is down":            reply(nil, errCacheTest),
		"unknown state":            reply([]any{int64(9)}, nil),
		"database, nothing cached": reply([]any{int64(1), int64(7), int64(1)}, nil),
		"database, cache used up":  reply([]any{int64(3), int64(1), int64(2), int64(7), int64(1)}, nil),
	} {
		_, err := NewSeqConversationCacheRedis(rdb, &seqSource{err: errCacheTest}).Malloc(cacheCtx, "si_a_b", 1)
		require.Error(t, err, name)
	}
	_, err := NewSeqConversationCacheRedis(reply(nil, nil), nil).Malloc(cacheCtx, "si_a_b", -1)
	require.Error(t, err)

	ctx, cancel := context.WithTimeout(cacheCtx, 20*time.Millisecond)
	defer cancel()
	_, err = NewSeqConversationCacheRedis(reply([]any{int64(2)}, nil), nil).Malloc(ctx, "si_a_b", 1)
	require.ErrorIs(t, err, context.DeadlineExceeded, "waiting for another server's lock ends with the request")
}

func TestCacheMaxSeqs(t *testing.T) {
	a, b := cachekey.GetMallocSeqKey("a"), cachekey.GetMallocSeqKey("b")
	rdb, mock := redismock.NewClientMock()
	c := NewSeqConversationCacheRedis(rdb, nil)
	mock.ExpectHGet(a, "CURR").SetVal("5")
	mock.ExpectHGet(b, "CURR").SetVal("6")
	got, err := c.GetMaxSeqs(cacheCtx, []string{"a", "b", "a"})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"a": 5, "b": 6}, got)

	mock.ExpectHMGet(a, "CURR", "TIME").SetVal([]any{"5", "50"})
	mock.ExpectHMGet(b, "CURR", "TIME").SetVal([]any{"6", nil})
	times, err := c.GetMaxSeqsWithTime(cacheCtx, []string{"a", "b"})
	require.NoError(t, err)
	require.Equal(t, map[string]database.SeqTime{"a": {Seq: 5, Time: 50}, "b": {Seq: 6}}, times)

	mock.ExpectHMGet(a, "CURR", "TIME").SetVal([]any{"5", "50"})
	mock.ExpectHMGet(b, "CURR", "TIME").SetVal([]any{nil, nil})
	times, err = c.GetCacheMaxSeqWithTime(cacheCtx, []string{"a", "b", "a"})
	require.NoError(t, err)
	require.Equal(t, map[string]database.SeqTime{"a": {Seq: 5, Time: 50}}, times, "only cached conversations")
	mock.ExpectHMGet(a, "CURR", "TIME").SetVal([]any{"x", "50"})
	_, err = c.GetCacheMaxSeqWithTime(cacheCtx, []string{"a"})
	require.Error(t, err)

	got, err = c.GetMaxSeqs(cacheCtx, nil)
	require.NoError(t, err)
	require.Empty(t, got)
	times, err = c.GetMaxSeqsWithTime(cacheCtx, nil)
	require.NoError(t, err)
	require.Empty(t, times)
	times, err = c.GetCacheMaxSeqWithTime(cacheCtx, nil)
	require.NoError(t, err)
	require.Empty(t, times)
	require.NoError(t, mock.ExpectationsWereMet())

	for _, ids := range [][]string{{"a"}, {"a", "b"}} { // Redis refuses every command
		_, err = c.GetMaxSeqs(cacheCtx, ids)
		require.Error(t, err)
		_, err = c.GetMaxSeqsWithTime(cacheCtx, ids)
		require.Error(t, err)
		_, err = c.GetCacheMaxSeqWithTime(cacheCtx, ids)
		require.Error(t, err)
	}

	single := NewSeqConversationCacheRedis(&scriptRedis{eval: func(int, []any) (any, error) {
		return []any{int64(0), int64(5), int64(50), int64(1700000000000)}, nil
	}}, nil)
	for _, ids := range [][]string{{"a"}, {"a", "a"}} {
		got, err = single.GetMaxSeqs(cacheCtx, ids)
		require.NoError(t, err)
		require.Equal(t, map[string]int64{"a": 5}, got)
		times, err = single.GetMaxSeqsWithTime(cacheCtx, ids)
		require.NoError(t, err)
		require.Equal(t, map[string]database.SeqTime{"a": {Seq: 5, Time: 1700000000000}}, times)
	}
}

func TestCacheReadSeqs_SetSeveral(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	c := NewSeqUserCacheRedis(rdb, nil)
	key := cachekey.GetSeqUserReadSeqKey("c", "alice")
	mock.ExpectHSet(key, "value", "9").SetVal(1)
	mock.ExpectExpire(key, 30*24*time.Hour).SetVal(true)
	require.NoError(t, c.SetUserReadSeqs(cacheCtx, "alice", map[string]int64{"c": 9}))
	require.NoError(t, c.SetUserReadSeqs(cacheCtx, "alice", nil))
	require.NoError(t, mock.ExpectationsWereMet())
	require.Error(t, c.SetUserReadSeqs(cacheCtx, "alice", map[string]int64{"c": 9}))
}

// ---- stream messages ----

func streamFields(extra map[string]string) map[string]string {
	fields := map[string]string{"sendUserID": "alice", "recvID": "bob", "sessionType": "1", "isEnd": "0", "updateTime": "123", "streamType": "text", "streamContent": "head"}
	for k, v := range extra {
		fields[k] = v
	}
	return fields
}

func TestCacheStream_CreateAndRead(t *testing.T) {
	key := cachekey.GetStreamMsgKey("c", "m")
	rdb, mock := redismock.NewClientMock()
	c := NewStreamMsg(rdb)
	mock.Regexp().ExpectHSet(key, "sendUserID", "alice").SetVal(1)
	mock.Regexp().ExpectHSet(key, "recvID", "bob").SetVal(1)
	mock.Regexp().ExpectHSet(key, "sessionType", "1").SetVal(1)
	mock.Regexp().ExpectHSet(key, "updateTime", `^\d{13}$`).SetVal(1)
	mock.Regexp().ExpectHSet(key, "isEnd", "false").SetVal(1)
	mock.Regexp().ExpectHSet(key, "streamType", "text").SetVal(1)
	mock.Regexp().ExpectHSet(key, "streamContent", "head").SetVal(1)
	mock.ExpectExpire(key, 24*time.Hour).SetVal(true)
	require.NoError(t, c.CreateStreamMsg(cacheCtx, "c", "m", &cache.StreamMsg{SendUserID: "alice", RecvID: "bob", SessionType: 1, StreamType: "text", StreamContent: "head"}))

	mock.ExpectHGetAll(key).SetVal(streamFields(map[string]string{"i_0": "a", "i_1": "b", "isEnd": "1"}))
	msg, err := c.GetStreamMsg(cacheCtx, "c", "m")
	require.NoError(t, err)
	require.Equal(t, &cache.StreamMsg{SendUserID: "alice", RecvID: "bob", SessionType: 1, StreamType: "text", StreamContent: "head", UpdateTime: 123, End: true, Packets: map[int64]string{0: "a", 1: "b"}}, msg)

	mock.ExpectHGet(key, "isEnd").SetVal("1")
	end, err := c.GetStreamMsgEnd(cacheCtx, "c", "m")
	require.NoError(t, err)
	require.True(t, end)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCacheStream_UnusableDataIsReported(t *testing.T) {
	for name, extra := range map[string]map[string]string{
		"missing packet": {"i_0": "a", "i_2": "c"}, "broken index": {"i_x": "a"}, "negative index": {"i_-1": "a"},
		"session type": {"sessionType": "x"}, "end flag": {"isEnd": "x"}, "time": {"updateTime": "x"},
	} {
		rdb, mock := redismock.NewClientMock()
		mock.ExpectHGetAll(cachekey.GetStreamMsgKey("c", "m")).SetVal(streamFields(extra))
		_, err := NewStreamMsg(rdb).GetStreamMsg(cacheCtx, "c", "m")
		require.Error(t, err, name)
	}
	rdb, mock := redismock.NewClientMock()
	mock.ExpectHGetAll(cachekey.GetStreamMsgKey("c", "m")).SetVal(nil)
	_, err := NewStreamMsg(rdb).GetStreamMsg(cacheCtx, "c", "m")
	require.True(t, errs.ErrRecordNotFound.Is(err))
	_, err = NewStreamMsg(rdb).GetStreamMsg(cacheCtx, "c", "m")
	require.Error(t, err)
}

func expectAppend(mock redismock.ClientMock, key string, packets map[string]string, order ...string) {
	for _, field := range order {
		mock.ExpectHSet(key, field, packets[field]).SetVal(1)
	}
	mock.ExpectHSet(key, "isEnd", true).SetVal(0)
	mock.Regexp().ExpectHSet(key, "updateTime", `^\d{13}$`).SetVal(0)
	mock.ExpectExpire(key, 24*time.Hour).SetVal(true)
}

func TestCacheStream_Append(t *testing.T) {
	key := cachekey.GetStreamMsgKey("c", "m")
	rdb, mock := redismock.NewClientMock()
	c := NewStreamMsg(rdb)
	packets := map[string]string{"i_3": "x", "i_4": "y"}
	expectAppend(mock, key, packets, "i_3", "i_4")
	mock.ExpectHMGet(key, "sendUserID", "recvID", "sessionType").SetVal([]any{"alice", "bob", "1"})
	msg, err := c.AppendStreamMsg(cacheCtx, "c", "m", 3, []string{"x", "y"}, true, false)
	require.NoError(t, err)
	require.Equal(t, &cache.StreamMsg{SendUserID: "alice", RecvID: "bob", SessionType: 1}, msg)

	expectAppend(mock, key, packets)
	mock.ExpectHGetAll(key).SetVal(streamFields(map[string]string{"i_0": "a", "isEnd": "1"}))
	msg, err = c.AppendStreamMsg(cacheCtx, "c", "m", 1, nil, true, true)
	require.NoError(t, err)
	require.Equal(t, map[int64]string{0: "a"}, msg.Packets)
	require.NoError(t, mock.ExpectationsWereMet())
	_, err = c.AppendStreamMsg(cacheCtx, "c", "m", 1, nil, true, true)
	require.Error(t, err)
}

// KNOWN ISSUE, current behavior.
// Appending to a stream message that expired or never existed must change nothing. The packets are
// written before the check, so a message without sender and session type is left behind for 24
// hours, and reading it fails with a parse error in place of "not found".
func TestKnownIssue_AppendingToAnUnknownStreamLeavesABrokenOne(t *testing.T) {
	key := cachekey.GetStreamMsgKey("c", "m")
	rdb, mock := redismock.NewClientMock()
	c := NewStreamMsg(rdb)
	expectAppend(mock, key, map[string]string{"i_0": "x"}, "i_0")
	mock.ExpectHMGet(key, "sendUserID", "recvID", "sessionType").SetVal([]any{nil, nil, nil})
	_, err := c.AppendStreamMsg(cacheCtx, "c", "m", 0, []string{"x"}, true, false)
	require.True(t, errs.ErrRecordNotFound.Is(err))
	require.NoError(t, mock.ExpectationsWereMet(), "the packet was written all the same")

	mock.ExpectHGetAll(key).SetVal(map[string]string{"i_0": "x", "isEnd": "1", "updateTime": "123"})
	_, err = c.GetStreamMsg(cacheCtx, "c", "m")
	require.Error(t, err)
	require.False(t, errs.ErrRecordNotFound.Is(err))
}

// ---- lock ----

type lockRedis struct {
	redis.UniversalClient
	busy     int // number of refused attempts
	err      error
	timeouts []time.Duration
	keys     []string
	unlocked []any
}

func (r *lockRedis) SetNX(_ context.Context, key string, _ any, timeout time.Duration) *redis.BoolCmd {
	r.keys, r.timeouts = append(r.keys, key), append(r.timeouts, timeout)
	r.busy--
	return redis.NewBoolResult(r.busy < 0, r.err)
}

func (r *lockRedis) Eval(ctx context.Context, _ string, keys []string, args ...any) *redis.Cmd {
	if ctx.Err() == nil {
		r.unlocked = append(r.unlocked, keys[0], args[0])
	}
	return redis.NewCmd(ctx)
}

func TestCacheLock(t *testing.T) {
	r := &lockRedis{busy: 1}
	value, err := NewLock(r).Lock(cacheCtx, "job", 3*time.Second)
	require.NoError(t, err)
	require.Len(t, value, 32)
	require.Equal(t, []string{"LOCK:job", "LOCK:job"}, r.keys, "tries again while somebody else holds it")
	require.Equal(t, 3*time.Second, r.timeouts[0])

	ctx, cancel := context.WithCancel(cacheCtx)
	cancel()
	NewLock(r).Unlock(ctx, "job", value)
	require.Equal(t, []any{"LOCK:job", value}, r.unlocked, "unlocks after the request was cancelled")

	r = &lockRedis{}
	_, err = NewLock(r).Lock(cacheCtx, "job", time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, 2*time.Minute, r.timeouts[0], "too short a timeout is replaced")

	_, err = NewLock(&lockRedis{busy: 1000}).Lock(ctx, "job", time.Second)
	require.ErrorIs(t, err, context.Canceled)
	_, err = NewLock(&lockRedis{err: errCacheTest}).Lock(cacheCtx, "job", time.Second)
	require.ErrorIs(t, err, errCacheTest)
}

// ---- key batches and scripts ----

func TestCacheProcessKeysBySlot(t *testing.T) {
	keys := make([]string, 101)
	for i := range keys {
		keys[i] = fmt.Sprint("k", i)
	}
	sizes := make(chan int, 10)
	err := ProcessKeysBySlot(cacheCtx, newMemRedis(), keys, func(_ context.Context, slot int64, keys []string) error {
		require.Zero(t, slot)
		sizes <- len(keys)
		return nil
	})
	require.NoError(t, err)
	close(sizes)
	total := []int{}
	for n := range sizes {
		total = append(total, n)
	}
	require.ElementsMatch(t, []int{50, 50, 1}, total)

	fail := func(context.Context, int64, []string) error { return errCacheTest }
	require.ErrorIs(t, ProcessKeysBySlot(cacheCtx, newMemRedis(), keys, fail), errCacheTest)
	require.NoError(t, ProcessKeysBySlot(cacheCtx, newMemRedis(), keys, fail, func(c *Config) { c.continueOnError = true }))
}

func TestCacheLuaScripts_ReloadAndFailures(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	keys := []string{"k"}
	noScript := redisError("NOSCRIPT No matching script")
	mock.ExpectEvalSha(deleteBatchScript.Hash(), keys, []any(nil)).SetErr(noScript)
	mock.Regexp().ExpectScriptLoad(".*").SetVal(deleteBatchScript.Hash())
	mock.ExpectEvalSha(deleteBatchScript.Hash(), keys, []any(nil)).SetVal(int64(1))
	require.NoError(t, LuaDeleteBatch(cacheCtx, rdb, keys), "a restarted Redis gets the script again")
	require.NoError(t, mock.ExpectationsWereMet())

	mock.ExpectEvalSha(getBatchScript.Hash(), keys, []any(nil)).SetVal("not a list")
	_, err := LuaGetBatch(cacheCtx, rdb, keys)
	require.Error(t, err)
	mock.ExpectEvalSha(getBatchScript.Hash(), keys, []any(nil)).SetErr(errCacheTest)
	_, err = LuaGetBatch(cacheCtx, rdb, keys)
	require.ErrorIs(t, err, errCacheTest)
	require.Error(t, LuaSetBatchWithCommonExpire(cacheCtx, rdb, keys, nil, 1))
	require.Error(t, LuaSetBatchWithIndividualExpire(cacheCtx, rdb, keys, []string{"v"}, nil))
}

type redisError string

func (e redisError) Error() string { return string(e) }
func (redisError) RedisError()     {}

func TestCacheStandaloneGateway_ExpiredAndBrokenEntries(t *testing.T) {
	rdb, mock := redismock.NewClientMock()
	g := NewStandaloneGatewayRedis(rdb, time.Minute)
	mock.ExpectHGetAll(standaloneGatewayHashKey).SetVal(map[string]string{"old": "1000", "new": fmt.Sprint(time.Now().UnixMilli())})
	addrs, err := g.GetGatewayAddrs(cacheCtx)
	require.NoError(t, err)
	require.Equal(t, "new", strings.Join(addrs, ","))
	mock.ExpectHGetAll(standaloneGatewayHashKey).SetVal(map[string]string{"a": "x"})
	_, err = g.GetGatewayAddrs(cacheCtx)
	require.Error(t, err)
	mock.ExpectHGetAll(standaloneGatewayHashKey).SetErr(errCacheTest)
	_, err = g.GetGatewayAddrs(cacheCtx)
	require.ErrorIs(t, err, errCacheTest)
}
