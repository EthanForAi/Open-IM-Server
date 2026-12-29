package rpccache

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/user"
)

type onlineNotice struct {
	userID    string
	platforms []int32
}

const onlineChannel = "online_change"

// newPartCache returns the cache used by the gateway: it only keeps the users that were asked for.
func newPartCache(t *testing.T, online map[string][]int32) (OnlineCache, *cacheRPC, *pubsubRedis, <-chan onlineNotice) {
	rpc := newCacheRPC()
	rpc.on("getUserStatus", func(_ context.Context, req, resp proto.Message) error {
		for _, id := range req.(*user.GetUserStatusReq).UserIDs {
			out := resp.(*user.GetUserStatusResp)
			out.StatusList = append(out.StatusList, &user.OnlineStatus{UserID: id, PlatformIDs: online[id]})
		}
		return nil
	})
	srv, rdb := newPubsubRedis(t)
	notices := make(chan onlineNotice, 10)
	c, err := NewOnlineCache(rpcli.NewUserClient(rpc), nil, rdb, false, func(_ context.Context, userID string, platformIDs []int32) {
		notices <- onlineNotice{userID, platformIDs}
	})
	require.NoError(t, err)
	srv.waitSubscribed(t, onlineChannel)
	return c, rpc, srv, notices
}

func waitNotice(t *testing.T, ch <-chan onlineNotice) onlineNotice {
	t.Helper()
	select {
	case n := <-ch:
		return n
	case <-time.After(cacheWait):
		t.Fatal("no notice")
		return onlineNotice{}
	}
}

func TestOnlineCache_AsksOnceThenFollowsChanges(t *testing.T) {
	ctx := context.Background()
	c, rpc, srv, notices := newPartCache(t, map[string][]int32{"alice": {1, 5}})
	c.WaitCache() // does not wait in this mode
	for range 2 {
		p, err := c.GetUserOnlinePlatform(ctx, "alice")
		require.NoError(t, err)
		assert.Equal(t, []int32{1, 5}, p)
		ok, err := c.GetUserOnline(ctx, "bob")
		require.NoError(t, err)
		assert.False(t, ok)
	}
	assert.Equal(t, 2, rpc.count("getUserStatus"), "offline users are remembered too")

	srv.publish(onlineChannel, "x:alice") // malformed messages are skipped
	srv.publish(onlineChannel, "1:")
	srv.publish(onlineChannel, "alice")
	assert.Equal(t, onlineNotice{"alice", []int32{}}, waitNotice(t, notices))
	srv.publish(onlineChannel, "2:7:bob")
	assert.Equal(t, onlineNotice{"bob", []int32{2, 7}}, waitNotice(t, notices))
	online, offline, err := c.GetUsersOnline(ctx, []string{"alice", "bob"})
	require.NoError(t, err)
	assert.Equal(t, []string{"bob"}, online)
	assert.Equal(t, []string{"alice"}, offline)
	assert.Equal(t, 2, rpc.count("getUserStatus"))

	srv.publish(onlineChannel, "1:carol")
	assert.Equal(t, "carol", waitNotice(t, notices).userID, "reported although not cached")
	ok, err := c.GetUserOnline(ctx, "carol")
	require.NoError(t, err)
	assert.False(t, ok, "asks the user service, which says offline")
	assert.Equal(t, 3, rpc.count("getUserStatus"))
}

func TestOnlineCache_BatchAndErrors(t *testing.T) {
	ctx := context.Background()
	c, rpc, _, _ := newPartCache(t, map[string][]int32{"a": {1}, "c": {5}})
	online, offline, err := c.GetUsersOnline(ctx, []string{"a", "b", "c", "d"})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a", "c"}, online)
	assert.ElementsMatch(t, []string{"b", "d"}, offline)
	online, offline, err = c.GetUsersOnline(ctx, nil)
	require.NoError(t, err)
	assert.Empty(t, online)
	assert.Empty(t, offline)

	rpc.answer("getUserStatus", nil, errCacheDownstream)
	_, _, err = c.GetUsersOnline(ctx, []string{"a", "x"})
	assert.ErrorIs(t, err, errCacheDownstream)
	_, err = c.GetUserOnline(ctx, "y")
	assert.ErrorIs(t, err, errCacheDownstream)
	_, err = c.GetUserOnlinePlatform(ctx, "y")
	assert.ErrorIs(t, err, errCacheDownstream)
	ok, err := c.GetUserOnline(ctx, "a")
	require.NoError(t, err, "cached users are still answered")
	assert.True(t, ok)
}

// newFullCache returns the cache used by the push service: it loads everybody who is online at the start.
func newFullCache(t *testing.T, load func(cursor uint64) *user.GetAllOnlineUsersResp) (OnlineCache, *cacheRPC, *pubsubRedis) {
	rpc := newCacheRPC()
	rpc.on("getAllOnlineUsers", func(_ context.Context, req, resp proto.Message) error {
		proto.Merge(resp, load(req.(*user.GetAllOnlineUsersReq).Cursor))
		return nil
	})
	srv, rdb := newPubsubRedis(t)
	c, err := NewOnlineCache(rpcli.NewUserClient(rpc), nil, rdb, true, nil)
	require.NoError(t, err)
	return c, rpc, srv
}

func usersOnline(t *testing.T, c OnlineCache, ids ...string) []string {
	t.Helper()
	online, offline, err := c.GetUsersOnline(context.Background(), ids)
	require.NoError(t, err)
	assert.Len(t, append(online, offline...), len(ids))
	return online
}

func onlineUser(id string, platforms ...int32) *user.OnlineStatus {
	return &user.OnlineStatus{UserID: id, Status: 1, PlatformIDs: platforms}
}

func TestOnlineCache_FullLoadsAllPagesThenFollowsChanges(t *testing.T) {
	c, rpc, srv := newFullCache(t, func(cursor uint64) *user.GetAllOnlineUsersResp {
		if cursor == 0 {
			return &user.GetAllOnlineUsersResp{NextCursor: 7, StatusList: []*user.OnlineStatus{onlineUser("a", 1), {UserID: "off"}}}
		}
		assert.EqualValues(t, 7, cursor)
		return &user.GetAllOnlineUsersResp{StatusList: []*user.OnlineStatus{onlineUser("b", 5)}}
	})
	c.WaitCache()
	assert.Equal(t, []string{"a", "b"}, usersOnline(t, c, "a", "b", "off", "unknown"))
	srv.waitSubscribed(t, onlineChannel)
	srv.publish(onlineChannel, "bad:payload")
	srv.publish(onlineChannel, "a")
	srv.publish(onlineChannel, "2:c")
	eventually(t, func() bool { return len(usersOnline(t, c, "c")) == 1 }, "login was not noticed")
	assert.Equal(t, []string{"b", "c"}, usersOnline(t, c, "a", "b", "c"))
	assert.Equal(t, 2, rpc.count("getAllOnlineUsers"), "nobody is asked for later")
}

func TestOnlineCache_FullAppliesChangesDuringTheLoadAfterwards(t *testing.T) {
	loading, finish := make(chan struct{}), make(chan struct{})
	c, _, srv := newFullCache(t, func(uint64) *user.GetAllOnlineUsersResp {
		close(loading)
		<-finish
		return &user.GetAllOnlineUsersResp{StatusList: []*user.OnlineStatus{onlineUser("a", 1), onlineUser("b", 1)}}
	})
	<-loading
	srv.waitSubscribed(t, onlineChannel)
	srv.publish(onlineChannel, "a") // logs out while the list with a is on its way
	waited := make(chan struct{})
	go func() { c.WaitCache(); close(waited) }()
	select {
	case <-waited:
		t.Fatal("WaitCache returned before the users were loaded")
	case <-time.After(20 * time.Millisecond):
	}
	close(finish)
	<-waited
	eventually(t, func() bool { return len(usersOnline(t, c, "a", "b")) == 1 }, "the logout was lost")
	assert.Equal(t, []string{"b"}, usersOnline(t, c, "a", "b"))
}

// KNOWN ISSUE, current behavior. With fullUserCache only GetUsersOnline works. The two methods for a single user
// read a cache that was not created and panic. The push service does not call them at present.
func TestKnownIssue_FullOnlineCachePanicsForSingleUsers(t *testing.T) {
	c, _, _ := newFullCache(t, func(uint64) *user.GetAllOnlineUsersResp { return &user.GetAllOnlineUsersResp{} })
	c.WaitCache()
	assert.Panics(t, func() { _, _ = c.GetUserOnline(context.Background(), "a") })
	assert.Panics(t, func() { _, _ = c.GetUserOnlinePlatform(context.Background(), "a") })
}

// KNOWN ISSUE, current behavior. A login that is published while the user service is asked for a batch is
// overwritten by the older answer. The user stays offline in this cache until the entry expires (15 minutes) or
// the next change. See the test of the same problem in pkg/localcache/lru.
func TestKnownIssue_LoginDuringABatchQueryIsLost(t *testing.T) {
	c, rpc, srv, notices := newPartCache(t, nil)
	rpc.on("getUserStatus", func(_ context.Context, _, resp proto.Message) error {
		srv.publish(onlineChannel, "1:alice")
		waitNotice(t, notices)
		resp.(*user.GetUserStatusResp).StatusList = []*user.OnlineStatus{{UserID: "alice"}} // read before the login
		return nil
	})
	usersOnline(t, c, "alice")
	assert.Empty(t, usersOnline(t, c, "alice"), "should be online")
}

func TestOnlineCache_StandaloneAsksEachTime(t *testing.T) {
	ctx := context.Background()
	rpc := newCacheRPC()
	rpc.on("getUserStatus", func(_ context.Context, req, resp proto.Message) error {
		if id := req.(*user.GetUserStatusReq).UserIDs[0]; id == "bad" {
			return errCacheDownstream
		} else if id == "a" {
			resp.(*user.GetUserStatusResp).StatusList = []*user.OnlineStatus{onlineUser("a", 1)}
		}
		return nil
	})
	c := disableOnlineCache{client: rpcli.NewUserClient(rpc)}
	c.WaitCache()
	p, err := c.GetUserOnlinePlatform(ctx, "a")
	require.NoError(t, err)
	assert.Equal(t, []int32{1}, p)
	assert.Equal(t, []string{"a"}, usersOnline(t, c, "a", "b"))
	assert.Equal(t, 3, rpc.count("getUserStatus"))
	_, _, err = c.GetUsersOnline(ctx, []string{"a", "bad"})
	assert.ErrorIs(t, err, errCacheDownstream)
}
