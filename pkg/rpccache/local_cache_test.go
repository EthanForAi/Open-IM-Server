package rpccache

import (
	"context"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/auth"
	"github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/user"
)

type localCaches struct {
	auth   *AuthLocalCache
	user   *UserLocalCache
	group  *GroupLocalCache
	friend *FriendLocalCache
	conv   *ConversationLocalCache
}

func newLocalCaches(rpc *cacheRPC, cfg *config.LocalCache, rdb redis.UniversalClient) *localCaches {
	return &localCaches{
		auth: NewAuthLocalCache(rpcli.NewAuthClient(rpc), cfg, rdb), user: NewUserLocalCache(rpcli.NewUserClient(rpc), cfg, rdb),
		group: NewGroupLocalCache(rpcli.NewGroupClient(rpc), cfg, rdb), friend: NewFriendLocalCache(rpcli.NewRelationClient(rpc), cfg, rdb),
		conv: NewConversationLocalCache(rpcli.NewConversationClient(rpc), cfg, rdb),
	}
}

// localReads lists every cached read: its RPC, two answers, how to read the value, and the deletion that must reach it.
var localReads = []struct {
	name, rpc, topic, key string
	first, second         proto.Message
	read                  func(ctx context.Context, c *localCaches) (any, error)
	want1, want2          any
}{
	{"token", "getExistingToken", "A", "UID_PID_TOKEN_STATUS:u:IOS",
		&auth.GetExistingTokenResp{TokenStates: map[string]int32{"t": 0}}, &auth.GetExistingTokenResp{TokenStates: map[string]int32{"t": 2}},
		func(ctx context.Context, c *localCaches) (any, error) { return c.auth.GetExistingToken(ctx, "u", 1) },
		map[string]int{"t": 0}, map[string]int{"t": 2}},
	{"user info", "getDesignateUsers", "U", "USER_INFO:u",
		&user.GetDesignateUsersResp{UsersInfo: []*sdkws.UserInfo{{UserID: "u", Nickname: "1"}}}, &user.GetDesignateUsersResp{UsersInfo: []*sdkws.UserInfo{{UserID: "u", Nickname: "2"}}},
		func(ctx context.Context, c *localCaches) (any, error) {
			v, err := c.user.GetUserInfo(ctx, "u")
			return v.GetNickname(), err
		}, "1", "2"},
	{"user receive option", "getGlobalRecvMessageOpt", "U", "USER_GLOBAL_RECV_MSG_OPT_KEY:u",
		&user.GetGlobalRecvMessageOptResp{GlobalRecvMsgOpt: 1}, &user.GetGlobalRecvMessageOptResp{GlobalRecvMsgOpt: 2},
		func(ctx context.Context, c *localCaches) (any, error) {
			return c.user.GetUserGlobalMsgRecvOpt(ctx, "u")
		}, int32(1), int32(2)},
	{"group info", "getGroupInfoCache", "G", "GROUP_INFO:g",
		&group.GetGroupInfoCacheResp{GroupInfo: &sdkws.GroupInfo{Status: 1}}, &group.GetGroupInfoCacheResp{GroupInfo: &sdkws.GroupInfo{Status: 2}},
		func(ctx context.Context, c *localCaches) (any, error) {
			v, err := c.group.GetGroupInfo(ctx, "g")
			return v.GetStatus(), err
		}, int32(1), int32(2)},
	{"group member", "getGroupMemberCache", "G", "GROUP_MEMBER_INFO:g-u",
		&group.GetGroupMemberCacheResp{Member: &sdkws.GroupMemberFullInfo{RoleLevel: 100}}, &group.GetGroupMemberCacheResp{Member: &sdkws.GroupMemberFullInfo{RoleLevel: 20}},
		func(ctx context.Context, c *localCaches) (any, error) {
			v, err := c.group.GetGroupMember(ctx, "g", "u")
			return v.GetRoleLevel(), err
		}, int32(100), int32(20)},
	{"group member IDs", "getGroupMemberUserIDs", "G", "GROUP_MEMBER_IDS:g",
		&group.GetGroupMemberUserIDsResp{UserIDs: []string{"a", "b"}}, &group.GetGroupMemberUserIDsResp{UserIDs: []string{"a"}},
		func(ctx context.Context, c *localCaches) (any, error) { return c.group.GetGroupMemberIDs(ctx, "g") }, []string{"a", "b"}, []string{"a"}},
	{"group member map", "getGroupMemberUserIDs", "G", "GROUP_MEMBER_IDS:g",
		&group.GetGroupMemberUserIDsResp{UserIDs: []string{"a", "b"}}, &group.GetGroupMemberUserIDsResp{UserIDs: []string{"a"}},
		func(ctx context.Context, c *localCaches) (any, error) { return c.group.GetGroupMemberIDMap(ctx, "g") },
		map[string]struct{}{"a": {}, "b": {}}, map[string]struct{}{"a": {}}},
	{"friend", "isFriend", "F", "FRIEND_IDS:f",
		&relation.IsFriendResp{InUser1Friends: true}, &relation.IsFriendResp{InUser2Friends: true},
		func(ctx context.Context, c *localCaches) (any, error) { return c.friend.IsFriend(ctx, "f", "u") }, true, false},
	{"black", "isBlack", "F", "BLACK_IDS:u",
		&relation.IsBlackResp{InUser2Blacks: true}, &relation.IsBlackResp{InUser1Blacks: true},
		func(ctx context.Context, c *localCaches) (any, error) { return c.friend.IsBlack(ctx, "b", "u") }, true, false},
	{"conversation IDs", "getConversationIDs", "C", "CONVERSATION_IDS:u",
		&conversation.GetConversationIDsResp{ConversationIDs: []string{"1"}}, &conversation.GetConversationIDsResp{ConversationIDs: []string{"2"}},
		func(ctx context.Context, c *localCaches) (any, error) { return c.conv.GetConversationIDs(ctx, "u") }, []string{"1"}, []string{"2"}},
	{"conversation option", "getConversation", "C", "CONVERSATION:u:c",
		&conversation.GetConversationResp{Conversation: &conversation.Conversation{RecvMsgOpt: 1}}, &conversation.GetConversationResp{Conversation: &conversation.Conversation{RecvMsgOpt: 2}},
		func(ctx context.Context, c *localCaches) (any, error) {
			return c.conv.GetSingleConversationRecvMsgOpt(ctx, "u", "c")
		}, int32(1), int32(2)},
	{"muted users", "getConversationNotReceiveMessageUserIDs", "C", "CONVERSATION_NOT_RECEIVE_MESSAGE_USER_IDS:c",
		&conversation.GetConversationNotReceiveMessageUserIDsResp{UserIDs: []string{"1"}}, &conversation.GetConversationNotReceiveMessageUserIDsResp{UserIDs: []string{"2"}},
		func(ctx context.Context, c *localCaches) (any, error) {
			return c.conv.GetConversationNotReceiveMessageUserIDs(ctx, "c")
		}, []string{"1"}, []string{"2"}},
	{"muted user map", "getConversationNotReceiveMessageUserIDs", "C", "CONVERSATION_NOT_RECEIVE_MESSAGE_USER_IDS:c",
		&conversation.GetConversationNotReceiveMessageUserIDsResp{UserIDs: []string{"1"}}, &conversation.GetConversationNotReceiveMessageUserIDsResp{UserIDs: []string{"2"}},
		func(ctx context.Context, c *localCaches) (any, error) {
			return c.conv.GetConversationNotReceiveMessageUserIDMap(ctx, "c")
		},
		map[string]struct{}{"1": {}}, map[string]struct{}{"2": {}}},
	{"pinned", "getPinnedConversationIDs", "C", "PINNED_CONVERSATION_IDS:u",
		&conversation.GetPinnedConversationIDsResp{ConversationIDs: []string{"1"}}, &conversation.GetPinnedConversationIDsResp{ConversationIDs: []string{"2"}},
		func(ctx context.Context, c *localCaches) (any, error) {
			return c.conv.GetPinnedConversationIDs(ctx, "u")
		}, []string{"1"}, []string{"2"}},
}

func TestLocalCache_HitThenReloadAfterDeleteNotice(t *testing.T) {
	ctx := context.Background()
	for _, tc := range localReads {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rpc := newCacheRPC()
			srv, rdb := newPubsubRedis(t)
			c := newLocalCaches(rpc, testLocalCache(), rdb)
			topics := map[string]bool{}
			for range 5 {
				topics[<-srv.subscribed] = true
			}
			assert.Equal(t, map[string]bool{"A": true, "U": true, "G": true, "F": true, "C": true}, topics)

			rpc.answer(tc.rpc, tc.first, nil)
			got, err := tc.read(ctx, c)
			require.NoError(t, err)
			assert.Equal(t, tc.want1, got)
			rpc.answer(tc.rpc, tc.second, nil)
			got, err = tc.read(ctx, c)
			require.NoError(t, err)
			assert.Equal(t, tc.want1, got, "from the cache")
			assert.Equal(t, 1, rpc.count(tc.rpc))

			srv.publish(tc.topic, "not json") // must not end the subscription
			srv.publishKeys(tc.topic)
			srv.publishKeys(tc.topic, "OTHER:key", tc.key)
			eventually(t, func() bool { got, err = tc.read(ctx, c); return err == nil && assert.ObjectsAreEqual(tc.want2, got) }, "value was not reloaded")
			assert.Equal(t, 2, rpc.count(tc.rpc))
		})
	}
}

func TestLocalCache_ErrorsAreCached(t *testing.T) {
	for _, tc := range localReads {
		t.Run(tc.name, func(t *testing.T) {
			rpc := newCacheRPC()
			_, rdb := newPubsubRedis(t)
			c := newLocalCaches(rpc, testLocalCache(), rdb)
			rpc.answer(tc.rpc, nil, servererrs.ErrRecordNotFound.Wrap())
			for range 2 {
				_, err := tc.read(context.Background(), c)
				assert.True(t, servererrs.ErrRecordNotFound.Is(err), "%v", err)
			}
			assert.Equal(t, 1, rpc.count(tc.rpc), "a missing record is not looked up each time")
		})
	}
}

func TestLocalCache_DisabledAlwaysAsks(t *testing.T) {
	for _, change := range []func(c *config.CacheConfig){
		func(c *config.CacheConfig) { c.SlotNum = 0 }, func(c *config.CacheConfig) { c.SlotSize = 0 },
	} {
		cfg := testLocalCache()
		for _, c := range []*config.CacheConfig{&cfg.Auth, &cfg.User, &cfg.Group, &cfg.Friend, &cfg.Conversation} {
			change(c)
		}
		for _, tc := range localReads {
			rpc := newCacheRPC()
			c := newLocalCaches(rpc, cfg, nil) // no subscription, so no Redis is needed
			rpc.answer(tc.rpc, tc.first, nil)
			_, err := tc.read(context.Background(), c)
			require.NoError(t, err)
			rpc.answer(tc.rpc, tc.second, nil)
			got, err := tc.read(context.Background(), c)
			require.NoError(t, err)
			assert.Equal(t, tc.want2, got, tc.name)
		}
	}
}

// KNOWN ISSUE, current behavior. An error is cached whatever its reason. When one request is cancelled while it
// loads a group, everybody else gets "context canceled" for the same group until failedExpire (5 seconds by
// default) has passed: messages to the group are refused. Only "not found" should be cached.
func TestKnownIssue_CancelledRequestFailsTheOthers(t *testing.T) {
	rpc := newCacheRPC()
	_, rdb := newPubsubRedis(t)
	c := newLocalCaches(rpc, testLocalCache(), rdb)
	rpc.on("getGroupInfoCache", func(ctx context.Context, _, _ proto.Message) error { return ctx.Err() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.group.GetGroupInfo(ctx, "g")
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.group.GetGroupInfo(context.Background(), "g")
	assert.ErrorIs(t, err, context.Canceled, "should be loaded again")
	assert.Equal(t, 1, rpc.count("getGroupInfoCache"))
}

// KNOWN ISSUE, current behavior. Group and user ID are joined with "-", which may be part of both. User "b-c" in
// group "a" and user "c" in group "a-b" share one entry, so one of them is given the role of the other. The Redis
// key is built the same way. The separator must be one that IDs cannot contain, such as ":".
func TestKnownIssue_GroupMemberKeysCollide(t *testing.T) {
	rpc := newCacheRPC()
	_, rdb := newPubsubRedis(t)
	c := newLocalCaches(rpc, testLocalCache(), rdb)
	rpc.on("getGroupMemberCache", func(_ context.Context, req, resp proto.Message) error {
		r := req.(*group.GetGroupMemberCacheReq)
		resp.(*group.GetGroupMemberCacheResp).Member = &sdkws.GroupMemberFullInfo{GroupID: r.GroupID, UserID: r.GroupMemberID}
		return nil
	})
	_, err := c.group.GetGroupMember(context.Background(), "a-b", "c")
	require.NoError(t, err)
	m, err := c.group.GetGroupMember(context.Background(), "a", "b-c")
	require.NoError(t, err)
	assert.Equal(t, "a-b", m.GroupID, "should be a")
}

func TestLocalCache_FriendRequestDirection(t *testing.T) {
	rpc := newCacheRPC()
	_, rdb := newPubsubRedis(t)
	c := newLocalCaches(rpc, testLocalCache(), rdb)
	rpc.on("isFriend", func(_ context.Context, req, resp proto.Message) error {
		r := req.(*relation.IsFriendReq)
		resp.(*relation.IsFriendResp).InUser1Friends = r.UserID1 == "alice" && r.UserID2 == "bob"
		return nil
	})
	rpc.on("isBlack", func(_ context.Context, req, resp proto.Message) error {
		r := req.(*relation.IsBlackReq)
		resp.(*relation.IsBlackResp).InUser2Blacks = r.UserID1 == "bob" && r.UserID2 == "alice"
		return nil
	})
	ctx := context.Background()
	for _, is := range []func(context.Context, string, string) (bool, error){c.friend.IsFriend, c.friend.IsBlack} {
		ok, err := is(ctx, "bob", "alice")
		require.NoError(t, err)
		assert.True(t, ok, "bob is on alice's list")
		ok, err = is(ctx, "alice", "bob")
		require.NoError(t, err)
		assert.False(t, ok, "the reverse is a different question")
	}
}

func TestLocalCache_Batches(t *testing.T) {
	ctx := context.Background()
	newBatch := func(bad error) *localCaches {
		rpc := newCacheRPC()
		_, rdb := newPubsubRedis(t)
		check := func(id string) error {
			if id == "bad" {
				return bad
			}
			return nil
		}
		rpc.on("getDesignateUsers", func(_ context.Context, req, resp proto.Message) error {
			id := req.(*user.GetDesignateUsersReq).UserIDs[0]
			resp.(*user.GetDesignateUsersResp).UsersInfo = []*sdkws.UserInfo{{UserID: id}}
			return check(id)
		})
		rpc.on("getGroupInfoCache", func(_ context.Context, req, resp proto.Message) error {
			id := req.(*group.GetGroupInfoCacheReq).GroupID
			resp.(*group.GetGroupInfoCacheResp).GroupInfo = &sdkws.GroupInfo{GroupID: id}
			return check(id)
		})
		rpc.on("getGroupMemberCache", func(_ context.Context, req, resp proto.Message) error {
			id := req.(*group.GetGroupMemberCacheReq).GroupMemberID
			resp.(*group.GetGroupMemberCacheResp).Member = &sdkws.GroupMemberFullInfo{UserID: id}
			return check(id)
		})
		rpc.on("getConversation", func(_ context.Context, req, resp proto.Message) error {
			id := req.(*conversation.GetConversationReq).ConversationID
			resp.(*conversation.GetConversationResp).Conversation = &conversation.Conversation{ConversationID: id}
			return check(id)
		})
		return newLocalCaches(rpc, testLocalCache(), rdb)
	}
	batches := map[string]func(c *localCaches, ids []string) ([]string, error){
		"users": func(c *localCaches, ids []string) ([]string, error) {
			list, err := c.user.GetUsersInfo(ctx, ids)
			return idsOf(list, (*sdkws.UserInfo).GetUserID), err
		},
		"user map": func(c *localCaches, ids []string) ([]string, error) {
			m, err := c.user.GetUsersInfoMap(ctx, ids)
			return keysOf(m, (*sdkws.UserInfo).GetUserID), err
		},
		"groups": func(c *localCaches, ids []string) ([]string, error) {
			list, err := c.group.GetGroupInfos(ctx, ids)
			return idsOf(list, (*sdkws.GroupInfo).GetGroupID), err
		},
		"members": func(c *localCaches, ids []string) ([]string, error) {
			list, err := c.group.GetGroupMembers(ctx, "g", ids)
			return idsOf(list, (*sdkws.GroupMemberFullInfo).GetUserID), err
		},
		"member map": func(c *localCaches, ids []string) ([]string, error) {
			m, err := c.group.GetGroupMemberInfoMap(ctx, "g", ids)
			return keysOf(m, (*sdkws.GroupMemberFullInfo).GetUserID), err
		},
		"conversations": func(c *localCaches, ids []string) ([]string, error) {
			list, err := c.conv.GetConversations(ctx, "u", ids)
			return idsOf(list, (*conversation.Conversation).GetConversationID), err
		},
	}
	var many []string
	for i := range 50 {
		many = append(many, fmt.Sprint(i))
	}
	for name, get := range batches {
		t.Run(name, func(t *testing.T) {
			c := newBatch(servererrs.ErrRecordNotFound.Wrap())
			got, err := get(c, nil)
			require.NoError(t, err)
			assert.Empty(t, got)
			got, err = get(c, append(many, "bad"))
			require.NoError(t, err)
			assert.ElementsMatch(t, many, got, "missing ones are left out")
			got, err = get(newBatch(errCacheDownstream), []string{"1", "bad"})
			assert.ErrorIs(t, err, errCacheDownstream)
			assert.Empty(t, got)
		})
	}
}

func idsOf[T any](list []T, id func(T) string) (out []string) {
	for _, v := range list {
		out = append(out, id(v))
	}
	return out
}

func keysOf[T any](m map[string]T, id func(T) string) (out []string) {
	for k, v := range m {
		if id(v) == k {
			out = append(out, k)
		}
	}
	return out
}

func TestCacheHelpers(t *testing.T) {
	lm, err := newListMap([]string{"a", "a", "b"}, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "a", "b"}, lm.List)
	assert.Len(t, lm.Map, 2)
	_, err = newListMap([]string{"a"}, errCacheDownstream)
	assert.ErrorIs(t, err, errCacheDownstream)

	b, err := respProtoMarshal(&sdkws.UserInfo{UserID: "u"}, nil)
	require.NoError(t, err)
	u, err := cacheUnmarshal[sdkws.UserInfo](b, nil)
	require.NoError(t, err)
	assert.Equal(t, "u", u.UserID)
	_, err = respProtoMarshal(nil, errCacheDownstream)
	assert.ErrorIs(t, err, errCacheDownstream)
	_, err = cacheUnmarshal[sdkws.UserInfo](nil, errCacheDownstream)
	assert.ErrorIs(t, err, errCacheDownstream)
	_, err = cacheUnmarshal[sdkws.UserInfo]([]byte{0xff}, nil)
	assert.Error(t, err)
	_, err = cacheProto[sdkws.UserInfo]{}.Unmarshal([]byte{0xff}, nil)
	assert.Error(t, err)
}
