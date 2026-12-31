package conversation

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/util/hashutil"
	"github.com/openimsdk/protocol/constant"
	pbconversation "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
)

// convOwnerCalls lists the RPCs which work on the data of one user, called for that user.
var convOwnerCalls = map[string]func(ctx context.Context, h *convHarness, owner string) error{
	"GetConversation": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetConversation(ctx, &pbconversation.GetConversationReq{OwnerUserID: owner, ConversationID: "si_alice_bob"})
		return err
	},
	"GetConversations": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetConversations(ctx, &pbconversation.GetConversationsReq{OwnerUserID: owner, ConversationIDs: []string{"si_alice_bob"}})
		return err
	},
	"GetAllConversations": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetAllConversations(ctx, &pbconversation.GetAllConversationsReq{OwnerUserID: owner})
		return err
	},
	"GetSortedConversationList": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetSortedConversationList(ctx, convPage(owner, 1, 10))
		return err
	},
	"GetConversationIDs": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetConversationIDs(ctx, &pbconversation.GetConversationIDsReq{UserID: owner})
		return err
	},
	"GetUserConversationIDsHash": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetUserConversationIDsHash(ctx, &pbconversation.GetUserConversationIDsHashReq{OwnerUserID: owner})
		return err
	},
	"GetOwnerConversation": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetOwnerConversation(ctx, &pbconversation.GetOwnerConversationReq{UserID: owner, Pagination: &sdkws.RequestPagination{PageNumber: 1, ShowNumber: 10}})
		return err
	},
	"GetNotNotifyConversationIDs": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetNotNotifyConversationIDs(ctx, &pbconversation.GetNotNotifyConversationIDsReq{UserID: owner})
		return err
	},
	"GetPinnedConversationIDs": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetPinnedConversationIDs(ctx, &pbconversation.GetPinnedConversationIDsReq{UserID: owner})
		return err
	},
	"GetFullOwnerConversationIDs": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetFullOwnerConversationIDs(ctx, &pbconversation.GetFullOwnerConversationIDsReq{UserID: owner})
		return err
	},
	"GetIncrementalConversation": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.GetIncrementalConversation(ctx, &pbconversation.GetIncrementalConversationReq{UserID: owner})
		return err
	},
	"UpdateConversation": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.UpdateConversation(ctx, &pbconversation.UpdateConversationReq{UserIDs: []string{owner}, ConversationID: "si_alice_bob", Ex: wrapperspb.String("x")})
		return err
	},
	"UpdateConversationsByUser": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.UpdateConversationsByUser(ctx, &pbconversation.UpdateConversationsByUserReq{UserID: owner, Ex: wrapperspb.String("x")})
		return err
	},
	"SetConversations": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.SetConversations(ctx, &pbconversation.SetConversationsReq{UserIDs: []string{owner}, Conversation: &pbconversation.ConversationReq{
			ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: "bob", Ex: wrapperspb.String("x"),
		}})
		return err
	},
	"DeleteConversations": func(ctx context.Context, h *convHarness, owner string) error {
		_, err := h.DeleteConversations(ctx, &pbconversation.DeleteConversationsReq{OwnerUserID: owner, ConversationIDs: []string{"si_alice_bob"}})
		return err
	},
}

func newConvAccessHarness(t *testing.T) *convHarness {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: "bob"})
	h.db.maxVersion = &model.VersionLog{ID: primitive.NewObjectID(), Version: 1}
	return h
}

func TestConversationAccess(t *testing.T) {
	for name, call := range convOwnerCalls {
		for _, tt := range []struct {
			who     string
			ctx     context.Context
			allowed bool
		}{
			{"owner", convAs("alice"), true},
			{"admin", convAs("imAdmin"), true},
			{"internal call", authverify.WithTempAdmin(convAs("bob")), true},
			{"other user", convAs("bob"), false},
			{"not logged in", convAs(""), false},
		} {
			t.Run(name+"/"+tt.who, func(t *testing.T) {
				h := newConvAccessHarness(t)
				err := call(tt.ctx, h, "alice")
				if tt.allowed {
					require.NoError(t, err)
					return
				}
				require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
				require.Empty(t, h.db.updates)
				require.Empty(t, h.db.upserts)
				require.Empty(t, h.db.userFields)
				require.Empty(t, h.db.deleted)
			})
		}
	}
}

// A failing dependency must reach the caller and must not leave a write or a notification behind.
func TestConversationQuery_DependencyFailureIsReturned(t *testing.T) {
	for name, methods := range map[string][]string{
		"GetConversation":             {"FindConversations"},
		"GetConversations":            {"FindConversations"},
		"GetAllConversations":         {"GetUserAllConversation"},
		"GetSortedConversationList":   {"GetConversationIDs", "FindConversations", "GetMaxSeqs", "GetMsgByConversationIDs", "GetDesignateUsers", "GetGroupsInfo", "GetHasReadSeqs"},
		"GetConversationIDs":          {"GetConversationIDs"},
		"GetUserConversationIDsHash":  {"GetUserConversationIDsHash"},
		"GetOwnerConversation":        {"GetOwnerConversation"},
		"GetNotNotifyConversationIDs": {"GetNotNotifyConversationIDs"},
		"GetPinnedConversationIDs":    {"GetPinnedConversationIDs"},
		"GetFullOwnerConversationIDs": {"FindMaxConversationUserVersionCache", "GetConversationIDs"},
		"GetIncrementalConversation":  {"FindMaxConversationUserVersionCache"},
		"UpdateConversation":          {"UpdateUsersConversationField"},
		"UpdateConversationsByUser":   {"UpdateUserConversations"},
		"SetConversations":            {"FindConversations", "SetUsersConversationFieldTx"},
		"DeleteConversations":         {"DeleteUsersConversations"},
	} {
		for _, method := range methods {
			t.Run(name+"/"+method, func(t *testing.T) {
				h := newConvAccessHarness(t)
				h.own("alice", &model.Conversation{ConversationID: "sg_g1", ConversationType: constant.ReadGroupChatType, GroupID: "g1"})
				h.msgs.maxSeqs = map[string]int64{"si_alice_bob": 1, "sg_g1": 1}
				h.msgs.latest = map[string]*sdkws.MsgData{
					"si_alice_bob": {SessionType: constant.SingleChatType, SendID: "bob", RecvID: "alice", SendTime: 1},
					"sg_g1":        {SessionType: constant.ReadGroupChatType, SendID: "bob", GroupID: "g1", SendTime: 2},
				}
				h.fail[method] = errConvStub
				require.ErrorIs(t, convOwnerCalls[name](convAs("alice"), h, "alice"), errConvStub)
				require.Empty(t, h.sentTips())
			})
		}
	}
}

func TestGetConversation(t *testing.T) {
	h := newConvHarness(t, nil)
	destructed := time.UnixMilli(1700000000123)
	h.own("alice", &model.Conversation{
		ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: "bob", RecvMsgOpt: constant.ReceiveNotNotifyMessage,
		IsPinned: true, IsPrivateChat: true, BurnDuration: 30, GroupAtType: 1, AttachedInfo: "info", Ex: "ex", MaxSeq: 9, MinSeq: 3,
		IsMsgDestruct: true, MsgDestructTime: 86400, LatestMsgDestructTime: destructed,
	})

	resp, err := h.GetConversation(convAs("alice"), &pbconversation.GetConversationReq{OwnerUserID: "alice", ConversationID: "si_alice_bob"})
	require.NoError(t, err)
	want := &pbconversation.Conversation{
		OwnerUserID: "alice", ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: "bob", RecvMsgOpt: constant.ReceiveNotNotifyMessage,
		IsPinned: true, IsPrivateChat: true, BurnDuration: 30, GroupAtType: 1, AttachedInfo: "info", Ex: "ex", MaxSeq: 9, MinSeq: 3,
		IsMsgDestruct: true, MsgDestructTime: 86400, LatestMsgDestructTime: destructed.UnixMilli(),
	}
	require.Equal(t, want, resp.Conversation)

	_, err = h.GetConversation(convAs("alice"), &pbconversation.GetConversationReq{OwnerUserID: "alice", ConversationID: "si_alice_carol"})
	require.True(t, errs.ErrRecordNotFound.Is(err), "got %v", err)
}

func TestGetConversations(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "a"}, &model.Conversation{ConversationID: "b"})
	ids := func(list []*pbconversation.Conversation) []string {
		res := []string{}
		for _, c := range list {
			res = append(res, c.ConversationID)
		}
		return res
	}

	resp, err := h.GetConversations(convAs("alice"), &pbconversation.GetConversationsReq{OwnerUserID: "alice", ConversationIDs: []string{"b", "missing"}})
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, ids(resp.Conversations), "unknown conversations are left out")

	resp, err = h.GetConversations(convAs("alice"), &pbconversation.GetConversationsReq{OwnerUserID: "alice", ConversationIDs: []string{}})
	require.NoError(t, err)
	require.Empty(t, resp.Conversations)

	all, err := h.GetAllConversations(convAs("alice"), &pbconversation.GetAllConversationsReq{OwnerUserID: "alice"})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, ids(all.Conversations))

	all, err = h.GetAllConversations(convAs("carol"), &pbconversation.GetAllConversationsReq{OwnerUserID: "carol"})
	require.NoError(t, err)
	require.Empty(t, all.Conversations)
}

func TestGetOwnerConversation_Pages(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "a"}, &model.Conversation{ConversationID: "b"}, &model.Conversation{ConversationID: "c"})
	for page, want := range map[int32][]string{1: {"a", "b"}, 2: {"c"}, 3: nil} {
		resp, err := h.GetOwnerConversation(convAs("alice"), &pbconversation.GetOwnerConversationReq{
			UserID: "alice", Pagination: &sdkws.RequestPagination{PageNumber: page, ShowNumber: 2},
		})
		require.NoError(t, err)
		require.EqualValues(t, 3, resp.Total)
		var got []string
		for _, c := range resp.Conversations {
			got = append(got, c.ConversationID)
		}
		require.Equal(t, want, got, "page %d", page)
	}
}

func TestConversationIDLists(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "a"}, &model.Conversation{ConversationID: "b"})
	h.db.hash, h.db.notNotify, h.db.pinned, h.db.notReceive = 77, []string{"a"}, []string{"b"}, []string{"bob"}
	ctx := convAs("alice")

	ids, err := h.GetConversationIDs(ctx, &pbconversation.GetConversationIDsReq{UserID: "alice"})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, ids.ConversationIDs)
	hash, err := h.GetUserConversationIDsHash(ctx, &pbconversation.GetUserConversationIDsHashReq{OwnerUserID: "alice"})
	require.NoError(t, err)
	require.EqualValues(t, 77, hash.Hash)
	quiet, err := h.GetNotNotifyConversationIDs(ctx, &pbconversation.GetNotNotifyConversationIDsReq{UserID: "alice"})
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, quiet.ConversationIDs)
	pinned, err := h.GetPinnedConversationIDs(ctx, &pbconversation.GetPinnedConversationIDsReq{UserID: "alice"})
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, pinned.ConversationIDs)
	users, err := h.GetConversationNotReceiveMessageUserIDs(ctx, &pbconversation.GetConversationNotReceiveMessageUserIDsReq{ConversationID: "a"})
	require.NoError(t, err)
	require.Equal(t, []string{"bob"}, users.UserIDs)

	h.fail["GetConversationNotReceiveMessageUserIDs"] = errConvStub
	_, err = h.GetConversationNotReceiveMessageUserIDs(ctx, &pbconversation.GetConversationNotReceiveMessageUserIDsReq{ConversationID: "a"})
	require.ErrorIs(t, err, errConvStub)
}

func TestGetConversationOfflinePushUserIDs(t *testing.T) {
	for _, tt := range []struct {
		name       string
		notReceive []string
		userIDs    []string
		want       []string
	}{
		{"nobody muted", nil, []string{"alice", "bob"}, []string{"alice", "bob"}},
		{"muted users are removed", []string{"bob", "carol"}, []string{"alice", "bob"}, []string{"alice"}},
		{"everybody muted", []string{"alice", "bob"}, []string{"alice", "bob"}, nil},
		{"duplicates are merged", []string{"bob"}, []string{"alice", "alice", "bob"}, []string{"alice"}},
		{"no candidates", []string{"bob"}, nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newConvHarness(t, nil)
			h.db.notReceive = tt.notReceive
			resp, err := h.GetConversationOfflinePushUserIDs(context.Background(), &pbconversation.GetConversationOfflinePushUserIDsReq{ConversationID: "sg_g1", UserIDs: tt.userIDs})
			require.NoError(t, err)
			require.ElementsMatch(t, tt.want, resp.UserIDs)
		})
	}
	h := newConvHarness(t, nil)
	_, err := h.GetConversationOfflinePushUserIDs(context.Background(), &pbconversation.GetConversationOfflinePushUserIDsReq{UserIDs: []string{"alice"}})
	require.True(t, errs.ErrArgs.Is(err), "got %v", err)
	h.fail["GetConversationNotReceiveMessageUserIDs"] = errConvStub
	_, err = h.GetConversationOfflinePushUserIDs(context.Background(), &pbconversation.GetConversationOfflinePushUserIDsReq{ConversationID: "sg_g1", UserIDs: []string{"alice"}})
	require.ErrorIs(t, err, errConvStub)
}

func convPage(userID string, page, show int32, ids ...string) *pbconversation.GetSortedConversationListReq {
	return &pbconversation.GetSortedConversationListReq{UserID: userID, ConversationIDs: ids, Pagination: &sdkws.RequestPagination{PageNumber: page, ShowNumber: show}}
}

func convElemIDs(resp *pbconversation.GetSortedConversationListResp) []string {
	res := []string{}
	for _, e := range resp.ConversationElems {
		res = append(res, e.ConversationID)
	}
	return res
}

// newConvSortedHarness gives alice two pinned and two normal conversations, each with a message at a different time.
func newConvSortedHarness(t *testing.T) *convHarness {
	h := newConvHarness(t, nil)
	h.own("alice",
		&model.Conversation{ConversationID: "si_alice_bob", UserID: "bob", RecvMsgOpt: constant.ReceiveNotNotifyMessage},
		&model.Conversation{ConversationID: "si_alice_carol", UserID: "carol", IsPinned: true},
		&model.Conversation{ConversationID: "sg_g1", GroupID: "g1", IsPinned: true},
		&model.Conversation{ConversationID: "sn_alice_system", UserID: "system"},
	)
	h.groups.groups["g1"] = &sdkws.GroupInfo{GroupID: "g1", GroupName: "team", FaceURL: "face-g1", MemberCount: 3, GroupType: 2}
	h.msgs.latest = map[string]*sdkws.MsgData{
		"si_alice_bob":    {ServerMsgID: "s1", ClientMsgID: "c1", SessionType: constant.SingleChatType, SendID: "alice", RecvID: "bob", SendTime: 400, ContentType: 101, MsgFrom: 100, Content: []byte("hi"), Ex: "ex"},
		"si_alice_carol":  {SessionType: constant.SingleChatType, SendID: "carol", RecvID: "alice", SendTime: 100},
		"sg_g1":           {SessionType: constant.ReadGroupChatType, SendID: "bob", GroupID: "g1", SendTime: 200},
		"sn_alice_system": {SessionType: constant.NotificationChatType, SendID: "system", RecvID: "alice", SendTime: 300},
	}
	h.msgs.maxSeqs = map[string]int64{"si_alice_bob": 10, "si_alice_carol": 5, "sg_g1": 7, "sn_alice_system": 1}
	h.msgs.readSeqs = map[string]int64{"si_alice_bob": 10, "si_alice_carol": 2, "sg_g1": 6}
	return h
}

func TestGetSortedConversationList(t *testing.T) {
	h := newConvSortedHarness(t)
	resp, err := h.GetSortedConversationList(convAs("alice"), convPage("alice", 1, 10))
	require.NoError(t, err)
	require.Equal(t, []string{"sg_g1", "si_alice_carol", "si_alice_bob", "sn_alice_system"}, convElemIDs(resp), "pinned first, then newest first")
	require.EqualValues(t, 4, resp.ConversationTotal)
	require.EqualValues(t, 0+3+1+1, resp.UnreadTotal)

	group, received, sent := resp.ConversationElems[0], resp.ConversationElems[1], resp.ConversationElems[2]
	require.True(t, group.IsPinned)
	require.EqualValues(t, 1, group.UnreadCount)
	require.Equal(t, &pbconversation.MsgInfo{
		SessionType: constant.ReadGroupChatType, SendID: "bob", SenderName: "nick-bob", LatestMsgRecvTime: 200,
		GroupID: "g1", GroupName: "team", GroupFaceURL: "face-g1", GroupMemberCount: 3, GroupType: 2,
	}, group.MsgInfo)
	require.EqualValues(t, 3, received.UnreadCount)
	require.Equal(t, "nick-carol", received.MsgInfo.SenderName)
	require.Equal(t, "face-carol", received.MsgInfo.FaceURL)
	require.False(t, sent.IsPinned)
	require.EqualValues(t, 0, sent.UnreadCount)
	require.EqualValues(t, constant.ReceiveNotNotifyMessage, sent.RecvMsgOpt)
	require.Equal(t, &pbconversation.MsgInfo{
		ServerMsgID: "s1", ClientMsgID: "c1", SessionType: constant.SingleChatType, SendID: "alice", RecvID: "bob", LatestMsgRecvTime: 400,
		SenderName: "nick-bob", FaceURL: "face-bob", ContentType: 101, MsgFrom: 100, Content: "hi", Ex: "ex",
	}, sent.MsgInfo, "a chat is shown with the name of the peer")
}

func TestGetSortedConversationList_PagesAndSelection(t *testing.T) {
	for _, tt := range []struct {
		name string
		req  *pbconversation.GetSortedConversationListReq
		want []string
	}{
		{"first page", convPage("alice", 1, 3), []string{"sg_g1", "si_alice_carol", "si_alice_bob"}},
		{"last page", convPage("alice", 2, 3), []string{"sn_alice_system"}},
		{"after the last page", convPage("alice", 3, 3), []string{}},
		{"page size zero", convPage("alice", 1, 0), []string{}},
		{"selected conversations", convPage("alice", 1, 10, "si_alice_bob", "si_alice_carol"), []string{"si_alice_carol", "si_alice_bob"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := newConvSortedHarness(t).GetSortedConversationList(convAs("alice"), tt.req)
			require.NoError(t, err)
			require.Equal(t, tt.want, convElemIDs(resp))
		})
	}
	h := newConvHarness(t, nil)
	_, err := h.GetSortedConversationList(convAs("alice"), convPage("alice", 1, 10))
	require.True(t, errs.ErrRecordNotFound.Is(err), "a user without conversations: got %v", err)
}

func TestGetSortedConversationList_WithoutMessagesAndUnknownUsers(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice",
		&model.Conversation{ConversationID: "new", CreateTime: time.UnixMilli(500)},
		&model.Conversation{ConversationID: "si_alice_deleted", UserID: "deleted"},
		&model.Conversation{ConversationID: "sg_gone", GroupID: "gone"},
	)
	h.msgs.maxSeqs = map[string]int64{"si_alice_deleted": 1, "sg_gone": 1}
	h.msgs.latest = map[string]*sdkws.MsgData{
		"si_alice_deleted": {SessionType: constant.SingleChatType, SendID: "deleted", RecvID: "alice", SendTime: 400},
		"sg_gone":          {SessionType: constant.ReadGroupChatType, SendID: "deleted", GroupID: "gone", SendTime: 300},
	}
	resp, err := h.GetSortedConversationList(convAs("alice"), convPage("alice", 1, 10))
	require.NoError(t, err)
	require.Equal(t, []string{"new", "si_alice_deleted", "sg_gone"}, convElemIDs(resp), "a conversation without messages is sorted by its creation time")
	require.Nil(t, resp.ConversationElems[0].MsgInfo)
	require.Empty(t, resp.ConversationElems[1].MsgInfo.SenderName)
	require.Equal(t, "gone", resp.ConversationElems[2].MsgInfo.GroupID)
	require.Empty(t, resp.ConversationElems[2].MsgInfo.GroupName)
}

// KNOWN ISSUE, current behavior. The list is sorted through a map keyed by time, so of two conversations with the same
// time only one is returned. Both must be in the list.
func TestKnownIssue_SortedListDropsConversationsWithSameTime(t *testing.T) {
	h := newConvSortedHarness(t)
	h.msgs.latest["sn_alice_system"].SendTime = h.msgs.latest["si_alice_bob"].SendTime
	resp, err := h.GetSortedConversationList(convAs("alice"), convPage("alice", 1, 10))
	require.NoError(t, err)
	require.Len(t, resp.ConversationElems, 3)
	require.EqualValues(t, 4, resp.ConversationTotal)
}

// KNOWN ISSUE, current behavior. ConversationTotal counts the latest messages, so conversations without a message are
// missing from it and a client which pages by the total stops too early. The total must be 2.
func TestKnownIssue_SortedListTotalIgnoresConversationsWithoutMessages(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "a", CreateTime: time.UnixMilli(1)}, &model.Conversation{ConversationID: "b", CreateTime: time.UnixMilli(2)})
	h.msgs.maxSeqs = map[string]int64{"a": 1}
	h.msgs.latest = map[string]*sdkws.MsgData{"a": {SessionType: constant.SingleChatType, SendID: "bob", RecvID: "alice", SendTime: 3}}
	resp, err := h.GetSortedConversationList(convAs("alice"), convPage("alice", 1, 10))
	require.NoError(t, err)
	require.Len(t, resp.ConversationElems, 2)
	require.EqualValues(t, 1, resp.ConversationTotal)
}

// KNOWN ISSUE, current behavior. The requested IDs are not limited to the conversations of the user before the sequences
// are read, so the totals tell alice how many messages bob and carol exchanged. Only 0 unread and 1 conversation are hers.
func TestKnownIssue_SortedListTotalsIncludeConversationsOfOthers(t *testing.T) {
	h := newConvSortedHarness(t)
	h.msgs.maxSeqs["si_bob_carol"] = 40
	h.msgs.latest["si_bob_carol"] = &sdkws.MsgData{SessionType: constant.SingleChatType, SendID: "bob", RecvID: "carol", SendTime: 9}
	resp, err := h.GetSortedConversationList(convAs("alice"), convPage("alice", 1, 10, "si_alice_bob", "si_bob_carol"))
	require.NoError(t, err)
	require.Equal(t, []string{"si_alice_bob"}, convElemIDs(resp))
	require.EqualValues(t, 40, resp.UnreadTotal)
	require.EqualValues(t, 2, resp.ConversationTotal)
}

func TestGetFullOwnerConversationIDs(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "a"}, &model.Conversation{ConversationID: "b"})
	h.db.maxVersion = &model.VersionLog{ID: primitive.NewObjectID(), Version: 12}
	call := func(userID string, hash uint64) *pbconversation.GetFullOwnerConversationIDsResp {
		resp, err := h.GetFullOwnerConversationIDs(convAs(userID), &pbconversation.GetFullOwnerConversationIDsReq{UserID: userID, IdHash: hash})
		require.NoError(t, err)
		require.EqualValues(t, 12, resp.Version)
		require.Equal(t, h.db.maxVersion.ID.Hex(), resp.VersionID)
		return resp
	}
	changed := call("alice", 1)
	require.False(t, changed.Equal)
	require.Equal(t, []string{"a", "b"}, changed.ConversationIDs)
	same := call("alice", hashutil.IdHash([]string{"a", "b"}))
	require.True(t, same.Equal)
	require.Empty(t, same.ConversationIDs, "the list is not sent again when the client already has it")
	require.True(t, call("nobody", 0).Equal, "no conversations on either side")
}

func TestGetIncrementalConversation(t *testing.T) {
	id := primitive.NewObjectID()
	logs := []model.VersionLogElem{
		{EID: "new", State: model.VersionStateInsert, Version: 6},
		{EID: "changed", State: model.VersionStateUpdate, Version: 7},
		{EID: "removed", State: model.VersionStateDelete, Version: 8},
	}
	for _, tt := range []struct {
		name      string
		versionID string
		version   uint64
		changes   *model.VersionLog
		full      bool
		queried   []uint
		delta     bool
	}{
		{"up to date", id.Hex(), 8, nil, false, nil, false},
		{"behind", id.Hex(), 5, &model.VersionLog{ID: id, Version: 8, Logs: logs, LogLen: 3}, false, []uint{5}, true},
		{"too far behind", id.Hex(), 1, &model.VersionLog{ID: id, Version: 8, LogLen: 500}, true, []uint{1}, false},
		{"client ahead of the server", id.Hex(), 99, &model.VersionLog{ID: id, Version: 8}, true, []uint{99}, false},
		{"first sync", "", 0, nil, true, nil, false},
		{"version zero", id.Hex(), 0, nil, true, nil, false},
		{"invalid version ID", "xyz", 5, nil, true, nil, false},
		{"version ID of another log", primitive.NewObjectID().Hex(), 8, nil, true, nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newConvHarness(t, nil)
			h.own("alice", &model.Conversation{ConversationID: "new"}, &model.Conversation{ConversationID: "changed"}, &model.Conversation{ConversationID: "same"})
			h.db.maxVersion, h.db.changes = &model.VersionLog{ID: id, Version: 8}, tt.changes
			resp, err := h.GetIncrementalConversation(convAs("alice"), &pbconversation.GetIncrementalConversationReq{UserID: "alice", VersionID: tt.versionID, Version: tt.version})
			require.NoError(t, err)
			require.Equal(t, tt.full, resp.Full)
			require.EqualValues(t, 8, resp.Version)
			require.Equal(t, id.Hex(), resp.VersionID)
			require.Equal(t, tt.queried, h.db.versionReq)
			if !tt.delta {
				require.Empty(t, resp.Insert)
				require.Empty(t, resp.Update)
				require.Empty(t, resp.Delete)
				return
			}
			require.Equal(t, []string{"removed"}, resp.Delete)
			require.Len(t, resp.Insert, 1)
			require.Equal(t, "new", resp.Insert[0].ConversationID)
			require.Len(t, resp.Update, 1)
			require.Equal(t, "changed", resp.Update[0].ConversationID)
		})
	}
}

func TestGetIncrementalConversation_Failure(t *testing.T) {
	id := primitive.NewObjectID()
	for _, method := range []string{"FindConversationUserVersion", "FindConversations"} {
		h := newConvHarness(t, nil)
		h.db.maxVersion = &model.VersionLog{ID: id, Version: 8}
		h.db.changes = &model.VersionLog{ID: id, Version: 8, LogLen: 1, Logs: []model.VersionLogElem{{EID: "a", State: model.VersionStateUpdate}}}
		h.fail[method] = errConvStub
		_, err := h.GetIncrementalConversation(convAs("alice"), &pbconversation.GetIncrementalConversationReq{UserID: "alice", VersionID: id.Hex(), Version: 5})
		require.ErrorIs(t, err, errConvStub, method)
	}
}
