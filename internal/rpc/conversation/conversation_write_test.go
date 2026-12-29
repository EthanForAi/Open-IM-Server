package conversation

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	pbconversation "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
	"go.mongodb.org/mongo-driver/mongo"
)

func convAdmin() context.Context { return convAs("imAdmin") }

func convSet(users []string, change func(*pbconversation.ConversationReq)) *pbconversation.SetConversationsReq {
	req := &pbconversation.ConversationReq{ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: "bob"}
	change(req)
	return &pbconversation.SetConversationsReq{UserIDs: users, Conversation: req}
}

func convChangeTip(userID, conversationID string) map[string]any {
	return map[string]any{"userID": userID, "conversationIDList": []any{conversationID}}
}

// ---- SetConversations ----

func TestSetConversations_WritesOnlyTheGivenField(t *testing.T) {
	for _, tt := range []struct {
		column string
		value  any
		change func(*pbconversation.ConversationReq)
	}{
		{"recv_msg_opt", int32(2), func(r *pbconversation.ConversationReq) { r.RecvMsgOpt = wrapperspb.Int32(2) }},
		{"is_pinned", true, func(r *pbconversation.ConversationReq) { r.IsPinned = wrapperspb.Bool(true) }},
		{"attached_info", "info", func(r *pbconversation.ConversationReq) { r.AttachedInfo = wrapperspb.String("info") }},
		{"ex", "ex", func(r *pbconversation.ConversationReq) { r.Ex = wrapperspb.String("ex") }},
		{"burn_duration", int32(30), func(r *pbconversation.ConversationReq) { r.BurnDuration = wrapperspb.Int32(30) }},
		{"group_at_type", int32(1), func(r *pbconversation.ConversationReq) { r.GroupAtType = wrapperspb.Int32(1) }},
		{"msg_destruct_time", int64(86400), func(r *pbconversation.ConversationReq) { r.MsgDestructTime = wrapperspb.Int64(86400) }},
		{"is_msg_destruct", true, func(r *pbconversation.ConversationReq) { r.IsMsgDestruct = wrapperspb.Bool(true) }},
	} {
		t.Run(tt.column, func(t *testing.T) {
			h := newConvHarness(t, nil)
			h.own("alice", &model.Conversation{ConversationID: "si_alice_bob"})
			_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, tt.change))
			require.NoError(t, err)
			require.Len(t, h.db.upserts, 1)
			require.Equal(t, []string{"alice"}, h.db.upserts[0].userIDs)
			require.Equal(t, map[string]any{tt.column: tt.value}, h.db.upserts[0].fields)
			require.Empty(t, h.db.private)
			tips := h.sentTips()
			require.Len(t, tips, 1)
			requireConvTip(t, tips[0], constant.ConversationChangeNotification, "alice", "alice", convChangeTip("alice", "si_alice_bob"))
		})
	}
}

// Setting a value back to false, zero or empty is a change like any other.
func TestSetConversations_ResetsToZeroValues(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "si_alice_bob", IsPinned: true, RecvMsgOpt: 2, Ex: "old", IsMsgDestruct: true, MsgDestructTime: 5})
	_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, func(r *pbconversation.ConversationReq) {
		r.IsPinned, r.RecvMsgOpt, r.Ex = wrapperspb.Bool(false), wrapperspb.Int32(0), wrapperspb.String("")
		r.IsMsgDestruct, r.MsgDestructTime = wrapperspb.Bool(false), wrapperspb.Int64(0)
	}))
	require.NoError(t, err)
	require.Len(t, h.db.upserts, 1)
	require.Equal(t, map[string]any{"is_pinned": false, "recv_msg_opt": int32(0), "ex": "", "is_msg_destruct": false, "msg_destruct_time": int64(0)}, h.db.upserts[0].fields)
}

func TestSetConversations_SkipsUsersWithoutAChange(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "sg_g1", GroupAtType: 1})
	h.own("bob", &model.Conversation{ConversationID: "sg_g1"})
	at := func(users ...string) *pbconversation.SetConversationsReq {
		return &pbconversation.SetConversationsReq{UserIDs: users, Conversation: &pbconversation.ConversationReq{
			ConversationID: "sg_g1", ConversationType: constant.ReadGroupChatType, GroupID: "g1", GroupAtType: wrapperspb.Int32(1),
		}}
	}
	_, err := h.SetConversations(convAdmin(), at("alice"))
	require.NoError(t, err)
	require.Empty(t, h.db.upserts, "nothing to write when the value is already set")

	_, err = h.SetConversations(convAdmin(), at("alice", "bob", "carol"))
	require.NoError(t, err)
	require.Len(t, h.db.upserts, 1)
	require.ElementsMatch(t, []string{"bob", "carol"}, h.db.upserts[0].userIDs)
	require.Equal(t, "g1", h.db.upserts[0].conversation.GroupID, "used to create the missing conversation of carol")
	require.EqualValues(t, constant.ReadGroupChatType, h.db.upserts[0].conversation.ConversationType)
	var notified []string
	for _, tip := range h.sentTips() {
		notified = append(notified, tip.to)
	}
	require.ElementsMatch(t, []string{"bob", "carol"}, notified)
}

func TestSetConversations_WithoutUsersOrFieldsWritesNothing(t *testing.T) {
	h := newConvHarness(t, nil)
	_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, func(*pbconversation.ConversationReq) {}))
	require.NoError(t, err)
	_, err = h.SetConversations(convAs("alice"), convSet([]string{}, func(r *pbconversation.ConversationReq) { r.IsPinned = wrapperspb.Bool(true) }))
	require.NoError(t, err)
	require.Empty(t, h.db.upserts)
	require.Empty(t, h.sentTips())
}

func TestSetConversations_OneForeignUserRejectsTheWholeRequest(t *testing.T) {
	h := newConvHarness(t, nil)
	_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice", "bob"}, func(r *pbconversation.ConversationReq) { r.IsPinned = wrapperspb.Bool(true) }))
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	require.Empty(t, h.db.upserts)
	require.Empty(t, h.sentTips())
}

func TestSetConversations_ChecksTheWriteGroup(t *testing.T) {
	for _, tt := range []struct {
		name  string
		group *sdkws.GroupInfo
		fail  error
		check func(err error) bool
	}{
		{"active", &sdkws.GroupInfo{GroupID: "g1", Status: constant.GroupOk}, nil, func(err error) bool { return err == nil }},
		{"muted", &sdkws.GroupInfo{GroupID: "g1", Status: constant.GroupStatusMuted}, nil, func(err error) bool { return err == nil }},
		{"dismissed", &sdkws.GroupInfo{GroupID: "g1", Status: constant.GroupStatusDismissed}, nil, servererrs.ErrDismissedAlready.Is},
		{"group service down", nil, errConvStub, func(err error) bool { return errors.Is(err, errConvStub) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newConvHarness(t, nil)
			h.groups.groups["g1"] = tt.group
			if tt.fail != nil {
				h.fail["GetGroupsInfo"] = tt.fail
			}
			_, err := h.SetConversations(convAdmin(), &pbconversation.SetConversationsReq{UserIDs: []string{"alice"}, Conversation: &pbconversation.ConversationReq{
				ConversationID: "g_g1", ConversationType: constant.WriteGroupChatType, GroupID: "g1", IsPinned: wrapperspb.Bool(true),
			}})
			require.True(t, tt.check(err), "got %v", err)
			require.Equal(t, err == nil, len(h.db.upserts) == 1)
		})
	}
}

func TestSetConversations_UnknownGroup(t *testing.T) {
	h := newConvHarness(t, nil)
	req := &pbconversation.SetConversationsReq{UserIDs: []string{"alice"}, Conversation: &pbconversation.ConversationReq{
		ConversationID: "g_g1", ConversationType: constant.WriteGroupChatType, GroupID: "g1", IsPinned: wrapperspb.Bool(true),
	}}
	_, err := h.SetConversations(convAdmin(), req)
	require.True(t, servererrs.ErrGroupIDNotFound.Is(err), "got %v", err)
	h.fail["GetGroupsInfo"] = errConvStub
	_, err = h.SetConversations(convAdmin(), req)
	require.ErrorIs(t, err, errConvStub)
	require.Empty(t, h.db.upserts)
}

func TestSetConversations_PrivateChat(t *testing.T) {
	for _, private := range []bool{true, false} {
		h := newConvHarness(t, nil)
		h.own("alice", &model.Conversation{ConversationID: "si_alice_bob", IsPrivateChat: !private})
		_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, func(r *pbconversation.ConversationReq) { r.IsPrivateChat = wrapperspb.Bool(private) }))
		require.NoError(t, err)
		require.Empty(t, h.db.upserts, "private chat is not an ordinary field")
		require.Len(t, h.db.private, 1)
		got := h.db.private[0]
		require.Equal(t, []any{"alice", "bob", "si_alice_bob", private}, []any{got.OwnerUserID, got.UserID, got.ConversationID, got.IsPrivateChat})
		tips := h.sentTips()
		require.Len(t, tips, 1)
		requireConvTip(t, tips[0], constant.ConversationPrivateChatNotification, "alice", "bob",
			map[string]any{"sendID": "alice", "recvID": "bob", "conversationID": "si_alice_bob", "isPrivate": private})
	}
}

func TestSetConversations_PrivateChatIsIgnoredForGroups(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "sg_g1"})
	h.groups.members["g1"] = []string{"alice"}
	_, err := h.SetConversations(convAs("alice"), &pbconversation.SetConversationsReq{UserIDs: []string{"alice"}, Conversation: &pbconversation.ConversationReq{
		ConversationID: "sg_g1", ConversationType: constant.ReadGroupChatType, GroupID: "g1", IsPrivateChat: wrapperspb.Bool(true),
	}})
	require.NoError(t, err)
	require.Empty(t, h.db.private)
	require.Empty(t, h.sentTips())
}

func TestSetConversations_PrivateChatFailureIsNotAnnounced(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "si_alice_bob"})
	h.fail["SyncPeerUserPrivateConversationTx"] = errConvStub
	_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, func(r *pbconversation.ConversationReq) { r.IsPrivateChat = wrapperspb.Bool(true) }))
	require.ErrorIs(t, err, errConvStub)
	require.Empty(t, h.sentTips())
}

// The conversations which SetConversations creates are sorted by this time until they have a message.
func TestSetConversations_CreatedConversationHasCreateTime(t *testing.T) {
	h := newConvHarness(t, nil)
	_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, func(r *pbconversation.ConversationReq) {
		r.IsPrivateChat, r.IsPinned = wrapperspb.Bool(true), wrapperspb.Bool(true)
	}))
	require.NoError(t, err)
	require.Len(t, h.db.private, 1)
	require.WithinDuration(t, time.Now(), h.db.private[0].CreateTime, time.Minute)
	require.Len(t, h.db.upserts, 1)
	require.WithinDuration(t, time.Now(), h.db.upserts[0].conversation.CreateTime, time.Minute)
}

func TestSetConversations_RejectsInvalidValues(t *testing.T) {
	for name, change := range map[string]func(*pbconversation.ConversationReq){
		"receive option too high": func(r *pbconversation.ConversationReq) { r.RecvMsgOpt = wrapperspb.Int32(3) },
		"receive option negative": func(r *pbconversation.ConversationReq) { r.RecvMsgOpt = wrapperspb.Int32(-1) },
		"burn duration":           func(r *pbconversation.ConversationReq) { r.BurnDuration = wrapperspb.Int32(-1) },
		"message destruct time":   func(r *pbconversation.ConversationReq) { r.MsgDestructTime = wrapperspb.Int64(-1) },
	} {
		t.Run(name, func(t *testing.T) {
			h := newConvHarness(t, nil)
			_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, change))
			require.True(t, errs.ErrArgs.Is(err), "got %v", err)
			require.Empty(t, h.db.upserts)
			require.Empty(t, h.sentTips())
		})
	}
	h := newConvHarness(t, nil)
	_, err := h.SetConversations(convAs("alice"), convSet([]string{"alice"}, func(r *pbconversation.ConversationReq) {
		r.RecvMsgOpt, r.BurnDuration, r.MsgDestructTime = wrapperspb.Int32(0), wrapperspb.Int32(0), wrapperspb.Int64(0)
	}))
	require.NoError(t, err)
	require.Len(t, h.db.upserts, 1)
}

// ---- SetConversation (deprecated) ----

func TestSetConversation(t *testing.T) {
	set := func() *pbconversation.SetConversationReq {
		return &pbconversation.SetConversationReq{Conversation: &pbconversation.Conversation{
			OwnerUserID: "alice", ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: "bob", IsPinned: true,
		}}
	}
	h := newConvHarness(t, nil)
	_, err := h.SetConversation(convAdmin(), set())
	require.NoError(t, err)
	require.Len(t, h.db.replaced["alice"], 1)
	got := h.db.replaced["alice"][0]
	require.Equal(t, []any{"alice", "si_alice_bob", "bob", true}, []any{got.OwnerUserID, got.ConversationID, got.UserID, got.IsPinned})
	require.WithinDuration(t, time.Now(), got.CreateTime, time.Minute)
	tips := h.sentTips()
	require.Len(t, tips, 1)
	requireConvTip(t, tips[0], constant.ConversationChangeNotification, "alice", "alice", convChangeTip("alice", "si_alice_bob"))

	h = newConvHarness(t, nil)
	h.fail["SetUserConversations"] = errConvStub
	_, err = h.SetConversation(convAdmin(), set())
	require.ErrorIs(t, err, errConvStub)
	require.Empty(t, h.sentTips())
}

func TestSetConversation_OnlyTheOwner(t *testing.T) {
	h := newConvHarness(t, nil)
	_, err := h.SetConversation(convAs("mallory"), &pbconversation.SetConversationReq{Conversation: &pbconversation.Conversation{
		OwnerUserID: "alice", ConversationID: "si_alice_mallory", ConversationType: constant.SingleChatType, UserID: "mallory", RecvMsgOpt: 1,
	}})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	require.Empty(t, h.db.replaced)

	_, err = h.SetConversation(convAs("alice"), &pbconversation.SetConversationReq{Conversation: &pbconversation.Conversation{
		OwnerUserID: "alice", ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: "bob",
	}})
	require.NoError(t, err)
	require.Len(t, h.db.replaced["alice"], 1)
}

// ---- UpdateConversation, UpdateConversationsByUser ----

func TestUpdateConversation(t *testing.T) {
	h := newConvHarness(t, nil)
	_, err := h.UpdateConversation(convAdmin(), &pbconversation.UpdateConversationReq{
		ConversationID: "si_alice_bob", UserIDs: []string{"alice", "bob"},
		RecvMsgOpt: wrapperspb.Int32(1), IsPinned: wrapperspb.Bool(true), AttachedInfo: wrapperspb.String("info"), IsPrivateChat: wrapperspb.Bool(true),
		Ex: wrapperspb.String("ex"), BurnDuration: wrapperspb.Int32(30), MinSeq: wrapperspb.Int64(2), MaxSeq: wrapperspb.Int64(9),
		GroupAtType: wrapperspb.Int32(3), MsgDestructTime: wrapperspb.Int64(60), IsMsgDestruct: wrapperspb.Bool(true), LatestMsgDestructTime: wrapperspb.Int64(1700000000123),
	})
	require.NoError(t, err)
	require.Equal(t, []convFieldUpdate{{[]string{"alice", "bob"}, "si_alice_bob", map[string]any{
		"recv_msg_opt": int32(1), "is_pinned": true, "attached_info": "info", "is_private_chat": true, "ex": "ex", "burn_duration": int32(30),
		"min_seq": int64(2), "max_seq": int64(9), "group_at_type": int32(3), "msg_destruct_time": int64(60), "is_msg_destruct": true,
		"latest_msg_destruct_time": time.UnixMilli(1700000000123),
	}}}, h.db.updates)

	_, err = h.UpdateConversation(convAdmin(), &pbconversation.UpdateConversationReq{ConversationID: "si_alice_bob", UserIDs: []string{"alice"}})
	require.NoError(t, err)
	require.Len(t, h.db.updates, 1, "a request without fields writes nothing")

	_, err = h.UpdateConversation(convAs("alice"), &pbconversation.UpdateConversationReq{ConversationID: "si_alice_bob", UserIDs: []string{"alice", "bob"}, Ex: wrapperspb.String("x")})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	require.Len(t, h.db.updates, 1)
}

func TestUpdateConversationsByUser(t *testing.T) {
	h := newConvHarness(t, nil)
	_, err := h.UpdateConversationsByUser(convAs("alice"), &pbconversation.UpdateConversationsByUserReq{UserID: "alice"})
	require.NoError(t, err)
	require.Empty(t, h.db.userFields)
	for _, ex := range []string{"new", ""} {
		_, err = h.UpdateConversationsByUser(convAs("alice"), &pbconversation.UpdateConversationsByUserReq{UserID: "alice", Ex: wrapperspb.String(ex)})
		require.NoError(t, err)
		require.Equal(t, map[string]map[string]any{"alice": {"ex": ex}}, h.db.userFields)
	}
}

// ---- creation ----

const convAllow = `{"actionCode":0,"errCode":0,"nextCode":0}`

func convSingle(kind int32) *pbconversation.CreateSingleChatConversationsReq {
	return &pbconversation.CreateSingleChatConversationsReq{SendID: "alice", RecvID: "bob", ConversationID: "id", ConversationType: kind}
}

func TestCreateSingleChatConversations(t *testing.T) {
	owners := func(h *convHarness) [][2]string {
		var res [][2]string
		for _, c := range h.db.created {
			require.Equal(t, "id", c.ConversationID)
			require.WithinDuration(t, time.Now(), c.CreateTime, time.Minute)
			res = append(res, [2]string{c.OwnerUserID, c.UserID})
		}
		return res
	}
	for _, tt := range []struct {
		name string
		kind int32
		want [][2]string
	}{
		{"single chat creates both sides", constant.SingleChatType, [][2]string{{"alice", "bob"}, {"bob", "alice"}}},
		{"notification creates the receiver", constant.NotificationChatType, [][2]string{{"bob", "alice"}}},
		{"other types create nothing", constant.ReadGroupChatType, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newConvHarness(t, nil)
			h.config.WebhooksConfig.AfterCreateSingleChatConversations = config.AfterConfig{Enable: true, Timeout: 5}
			_, err := h.CreateSingleChatConversations(context.Background(), convSingle(tt.kind))
			require.NoError(t, err)
			require.Equal(t, tt.want, owners(h))
			for _, c := range h.db.created {
				require.Equal(t, tt.kind, c.ConversationType)
			}
			require.Empty(t, h.sentTips(), "created without a notification")
			var after [][2]string
			for _, body := range h.sentHooks(callbackstruct.CallbackAfterCreateSingleChatConversationsCommand) {
				after = append(after, [2]string{body["ownerUserId"].(string), body["userId"].(string)})
			}
			require.Equal(t, tt.want, after)
		})
	}
}

func TestCreateSingleChatConversations_WebhookSetsFields(t *testing.T) {
	for _, kind := range []int32{constant.SingleChatType, constant.NotificationChatType} {
		h := newConvHarness(t, func(string, map[string]any) string {
			return `{"recvMsgOpt":2,"isPinned":true,"isPrivateChat":true,"burnDuration":30,"groupAtType":1,"attachedInfo":"info","ex":"ex"}`
		})
		h.config.WebhooksConfig.BeforeCreateSingleChatConversations = config.BeforeConfig{Enable: true, Timeout: 5}
		_, err := h.CreateSingleChatConversations(context.Background(), convSingle(kind))
		require.NoError(t, err)
		require.NotEmpty(t, h.db.created)
		c := h.db.created[0]
		require.Equal(t, []any{int32(2), true, true, int32(30), int32(1), "info", "ex"},
			[]any{c.RecvMsgOpt, c.IsPinned, c.IsPrivateChat, c.BurnDuration, c.GroupAtType, c.AttachedInfo, c.Ex})
	}
}

func TestCreateSingleChatConversations_WebhookRejects(t *testing.T) {
	for _, kind := range []int32{constant.SingleChatType, constant.NotificationChatType} {
		h := newConvHarness(t, func(string, map[string]any) string {
			return `{"actionCode":0,"errCode":5001,"errMsg":"no","nextCode":1}`
		})
		h.config.WebhooksConfig.BeforeCreateSingleChatConversations = config.BeforeConfig{Enable: true, Timeout: 5}
		h.config.WebhooksConfig.AfterCreateSingleChatConversations = config.AfterConfig{Enable: true, Timeout: 5}
		_, err := h.CreateSingleChatConversations(context.Background(), convSingle(kind))
		var code errs.CodeError
		require.ErrorAs(t, err, &code)
		require.Equal(t, 5001, code.Code())
		require.Empty(t, h.db.created)
		require.Empty(t, h.sentHooks(callbackstruct.CallbackAfterCreateSingleChatConversationsCommand))
	}
}

// Each side has its own callback, and the answer changes only that side.
func TestCreateSingleChatConversations_WebhookPerSide(t *testing.T) {
	for _, pinned := range []string{"alice", "bob"} {
		h := newConvHarness(t, func(_ string, body map[string]any) string {
			if body["ownerUserId"] == pinned {
				return `{"isPinned":true}`
			}
			return convAllow
		})
		h.config.WebhooksConfig.BeforeCreateSingleChatConversations = config.BeforeConfig{Enable: true, Timeout: 5}
		_, err := h.CreateSingleChatConversations(context.Background(), convSingle(constant.SingleChatType))
		require.NoError(t, err)
		var asked [][2]any
		for _, body := range h.sentHooks(callbackstruct.CallbackBeforeCreateSingleChatConversationsCommand) {
			asked = append(asked, [2]any{body["ownerUserId"], body["userId"]})
		}
		require.Equal(t, [][2]any{{"alice", "bob"}, {"bob", "alice"}}, asked)
		require.Len(t, h.db.created, 2)
		for _, c := range h.db.created {
			require.Equal(t, c.OwnerUserID == pinned, c.IsPinned)
		}
	}
}

func TestCreateSingleChatConversations_RejectedSideCreatesNothing(t *testing.T) {
	for _, rejected := range []string{"alice", "bob"} {
		h := newConvHarness(t, func(_ string, body map[string]any) string {
			if body["ownerUserId"] == rejected {
				return `{"actionCode":0,"errCode":5001,"nextCode":1}`
			}
			return convAllow
		})
		h.config.WebhooksConfig.BeforeCreateSingleChatConversations = config.BeforeConfig{Enable: true, Timeout: 5}
		_, err := h.CreateSingleChatConversations(context.Background(), convSingle(constant.SingleChatType))
		require.Error(t, err)
		require.Empty(t, h.db.created)
	}
}

func TestCreateSingleChatConversations_DatabaseFailure(t *testing.T) {
	duplicate := errs.WrapMsg(mongo.WriteException{WriteErrors: mongo.WriteErrors{{Code: 11000}}}, "exists")
	for _, tt := range []struct {
		name  string
		kind  int32
		err   error
		owner string // whose conversation can't be created, empty for all
		want  error
		after []string
	}{
		{"both sides", constant.SingleChatType, errConvStub, "", errConvStub, nil},
		{"sender", constant.SingleChatType, errConvStub, "alice", errConvStub, []string{"bob"}},
		{"receiver", constant.SingleChatType, errConvStub, "bob", errConvStub, []string{"alice"}},
		{"notification", constant.NotificationChatType, errConvStub, "", errConvStub, nil},
		{"sender has it already", constant.SingleChatType, duplicate, "alice", nil, []string{"bob"}},
		{"both have it already", constant.SingleChatType, duplicate, "", nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newConvHarness(t, nil)
			h.config.WebhooksConfig.AfterCreateSingleChatConversations = config.AfterConfig{Enable: true, Timeout: 5}
			h.fail["CreateConversation "+tt.owner] = tt.err
			if tt.owner == "" {
				h.fail["CreateConversation"] = tt.err
			}
			_, err := h.CreateSingleChatConversations(context.Background(), convSingle(tt.kind))
			require.ErrorIs(t, err, tt.want)
			var created, after []string
			for _, c := range h.db.created {
				created = append(created, c.OwnerUserID)
			}
			for _, body := range h.sentHooks(callbackstruct.CallbackAfterCreateSingleChatConversationsCommand) {
				after = append(after, body["ownerUserId"].(string))
			}
			require.Equal(t, tt.after, created)
			require.Equal(t, tt.after, after)
		})
	}
}

func TestCreateGroupChatConversations(t *testing.T) {
	h := newConvHarness(t, func(command string, _ map[string]any) string {
		if command == callbackstruct.CallbackBeforeCreateGroupChatConversationsCommand {
			return `{"recvMsgOpt":2,"isPinned":true,"isPrivateChat":true,"burnDuration":30,"groupAtType":1,"attachedInfo":"info","ex":"ex"}`
		}
		return convAllow
	})
	h.config.WebhooksConfig.BeforeCreateGroupChatConversations = config.BeforeConfig{Enable: true, Timeout: 5}
	h.config.WebhooksConfig.AfterCreateGroupChatConversations = config.AfterConfig{Enable: true, Timeout: 5}
	_, err := h.CreateGroupChatConversations(context.Background(), &pbconversation.CreateGroupChatConversationsReq{GroupID: "g1", UserIDs: []string{"alice", "bob"}})
	require.NoError(t, err)
	require.Equal(t, []string{"alice", "bob"}, h.db.groupUsers)
	c := h.db.groupConv
	require.Equal(t, []any{"sg_g1", "g1", int32(constant.ReadGroupChatType)}, []any{c.ConversationID, c.GroupID, c.ConversationType})
	require.Equal(t, []any{int32(2), true, true, int32(30), int32(1), "info", "ex"},
		[]any{c.RecvMsgOpt, c.IsPinned, c.IsPrivateChat, c.BurnDuration, c.GroupAtType, c.AttachedInfo, c.Ex})
	require.WithinDuration(t, time.Now(), c.CreateTime, time.Minute)
	require.Equal(t, []convSeqWrite{{"sg_g1", []string{"alice", "bob"}, 0}}, h.msgs.maxWrites, "members who come back can read new messages again")
	after := h.sentHooks(callbackstruct.CallbackAfterCreateGroupChatConversationsCommand)
	require.Len(t, after, 1)
	require.Equal(t, "g1", after[0]["groupId"])
	require.Equal(t, true, after[0]["isPinned"])
}

func TestCreateGroupChatConversations_Failure(t *testing.T) {
	req := &pbconversation.CreateGroupChatConversationsReq{GroupID: "g1", UserIDs: []string{"alice"}}
	for _, method := range []string{"CreateGroupChatConversation", "SetUserConversationMaxSeq"} {
		h := newConvHarness(t, nil)
		h.config.WebhooksConfig.AfterCreateGroupChatConversations = config.AfterConfig{Enable: true, Timeout: 5}
		h.fail[method] = errConvStub
		_, err := h.CreateGroupChatConversations(context.Background(), req)
		require.ErrorIs(t, err, errConvStub, method)
		require.Empty(t, h.msgs.maxWrites)
		require.Empty(t, h.sentHooks(callbackstruct.CallbackAfterCreateGroupChatConversationsCommand))
	}
	for answer, want := range map[string]int{`{"actionCode":0,"errCode":5001,"nextCode":1}`: 5001, "not json": servererrs.ErrData.Code()} {
		h := newConvHarness(t, func(string, map[string]any) string { return answer })
		h.config.WebhooksConfig.BeforeCreateGroupChatConversations = config.BeforeConfig{Enable: true, Timeout: 5}
		_, err := h.CreateGroupChatConversations(context.Background(), req)
		var code errs.CodeError
		require.ErrorAs(t, err, &code)
		require.Equal(t, want, code.Code())
		require.Nil(t, h.db.groupConv)
	}
}

// KNOWN ISSUE, current behavior. The option failedContinue of webhooks.yml is never read, so a broken callback server
// blocks the creation even when the option is on. With it on, the conversation must be created.
func TestKnownIssue_WebhookFailedContinueIsIgnored(t *testing.T) {
	h := newConvHarness(t, func(string, map[string]any) string { return "not json" })
	h.config.WebhooksConfig.BeforeCreateGroupChatConversations = config.BeforeConfig{Enable: true, Timeout: 5, FailedContinue: true}
	_, err := h.CreateGroupChatConversations(context.Background(), &pbconversation.CreateGroupChatConversationsReq{GroupID: "g1", UserIDs: []string{"alice"}})
	require.Error(t, err)
	require.Nil(t, h.db.groupConv)
}

// ---- sequences ----

func TestSetConversationMaxAndMinSeq(t *testing.T) {
	users := []string{"alice", "bob"}
	for _, tt := range []struct {
		name, column, rpc string
		call              func(h *convHarness) error
		written           func(h *convHarness) []convSeqWrite
	}{
		{"max", "max_seq", "SetUserConversationMaxSeq", func(h *convHarness) error {
			_, err := h.SetConversationMaxSeq(context.Background(), &pbconversation.SetConversationMaxSeqReq{ConversationID: "sg_g1", OwnerUserID: users, MaxSeq: 8})
			return err
		}, func(h *convHarness) []convSeqWrite { return h.msgs.maxWrites }},
		{"min", "min_seq", "SetUserConversationsMinSeq", func(h *convHarness) error {
			_, err := h.SetConversationMinSeq(context.Background(), &pbconversation.SetConversationMinSeqReq{ConversationID: "sg_g1", OwnerUserID: users, MinSeq: 8})
			return err
		}, func(h *convHarness) []convSeqWrite { return h.msgs.minWrites }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newConvHarness(t, nil)
			require.NoError(t, tt.call(h))
			require.Equal(t, []convSeqWrite{{"sg_g1", users, 8}}, tt.written(h))
			require.Equal(t, []convFieldUpdate{{users, "sg_g1", map[string]any{tt.column: int64(8)}}}, h.db.updates)
			tips := h.sentTips()
			require.Len(t, tips, 2)
			for i, user := range users {
				requireConvTip(t, tips[i], constant.ConversationChangeNotification, user, user, convChangeTip(user, "sg_g1"))
			}

			h = newConvHarness(t, nil)
			h.fail[tt.rpc] = errConvStub
			require.ErrorIs(t, tt.call(h), errConvStub)
			require.Empty(t, h.db.updates)
			require.Empty(t, h.sentTips())

			h = newConvHarness(t, nil)
			h.fail["UpdateUsersConversationField"] = errConvStub
			require.ErrorIs(t, tt.call(h), errConvStub)
			require.Empty(t, h.sentTips())
		})
	}
}

// ---- message destruct ----

const convNow = int64(1700000000000)

func TestClearUserConversationMsg(t *testing.T) {
	h := newConvHarness(t, nil)
	h.db.random = []*model.Conversation{
		{OwnerUserID: "alice", ConversationID: "old messages", IsMsgDestruct: true, MsgDestructTime: 60},
		{OwnerUserID: "bob", ConversationID: "nothing expired", IsMsgDestruct: true, MsgDestructTime: 60},
		{OwnerUserID: "carol", ConversationID: "switched off", MsgDestructTime: 60},
		{OwnerUserID: "dave", ConversationID: "no duration", IsMsgDestruct: true},
	}
	h.msgs.seqByTime = map[string]int64{"old messages": 7, "switched off": 7, "no duration": 7}

	resp, err := h.ClearUserConversationMsg(context.Background(), &pbconversation.ClearUserConversationMsgReq{Timestamp: convNow, Limit: 100})
	require.NoError(t, err)
	require.EqualValues(t, 4, resp.Count, "the cron task uses the count to decide whether there is more")
	require.Equal(t, []int64{convNow, 100}, h.db.randomArgs)
	require.Equal(t, map[string]int64{"old messages": convNow - 60_000, "nothing expired": convNow - 60_000}, h.msgs.timeQueries)
	require.Equal(t, []convSeqWrite{{"old messages", []string{"alice"}, 8}}, h.msgs.minWrites, "everything up to the last expired message is hidden")
	now := time.UnixMilli(convNow)
	require.Equal(t, []convFieldUpdate{
		{[]string{"alice"}, "old messages", map[string]any{"latest_msg_destruct_time": now, "min_seq": int64(8)}},
		{[]string{"bob"}, "nothing expired", map[string]any{"latest_msg_destruct_time": now}},
	}, h.db.updates)
	tips := h.sentTips()
	require.Len(t, tips, 2)
	requireConvTip(t, tips[0], constant.ConversationChangeNotification, "alice", "alice", convChangeTip("alice", "old messages"))
	requireConvTip(t, tips[1], constant.ConversationChangeNotification, "bob", "bob", convChangeTip("bob", "nothing expired"))
}

func TestClearUserConversationMsg_Failure(t *testing.T) {
	for _, tt := range []struct {
		method string
		seq    int64
	}{{"FindRandConversation", 7}, {"GetLastMessageSeqByTime", 7}, {"SetUserConversationsMinSeq", 7}, {"UpdateUsersConversationField", 7}, {"UpdateUsersConversationField", 0}} {
		h := newConvHarness(t, nil)
		h.db.random = []*model.Conversation{{OwnerUserID: "alice", ConversationID: "c", IsMsgDestruct: true, MsgDestructTime: 60}}
		h.msgs.seqByTime = map[string]int64{"c": tt.seq}
		h.fail[tt.method] = errConvStub
		_, err := h.ClearUserConversationMsg(context.Background(), &pbconversation.ClearUserConversationMsgReq{Timestamp: convNow, Limit: 1})
		require.ErrorIs(t, err, errConvStub, tt.method)
		require.Empty(t, h.db.updates)
		require.Empty(t, h.sentTips())
	}
}

// KNOWN ISSUE, current behavior. The minimum sequence is written without comparing it with the current one. A user who
// cleared the history up to 100 sees messages 51 to 100 again after the task ran. The minimum must never go back.
func TestKnownIssue_MessageDestructBringsClearedMessagesBack(t *testing.T) {
	h := newConvHarness(t, nil)
	h.db.random = []*model.Conversation{{OwnerUserID: "alice", ConversationID: "c", MinSeq: 101, IsMsgDestruct: true, MsgDestructTime: 7 * 86400}}
	h.msgs.seqByTime = map[string]int64{"c": 50}
	_, err := h.ClearUserConversationMsg(context.Background(), &pbconversation.ClearUserConversationMsgReq{Timestamp: convNow, Limit: 1})
	require.NoError(t, err)
	require.Equal(t, []convSeqWrite{{"c", []string{"alice"}, 51}}, h.msgs.minWrites)
	require.Equal(t, int64(51), h.db.updates[0].fields["min_seq"])
}

// ---- deletion ----

func TestDeleteConversations(t *testing.T) {
	daysAgo := func(days float64) int64 {
		return time.Now().Add(-time.Duration(days * 24 * float64(time.Hour))).UnixMilli()
	}
	newHarness := func() *convHarness {
		h := newConvHarness(t, nil)
		h.own("alice", &model.Conversation{ConversationID: "old"}, &model.Conversation{ConversationID: "recent"}, &model.Conversation{ConversationID: "empty"})
		h.msgs.latest = map[string]*sdkws.MsgData{"old": {SendTime: daysAgo(8)}, "recent": {SendTime: daysAgo(6)}}
		return h
	}
	for _, tt := range []struct {
		name string
		req  *pbconversation.DeleteConversationsReq
		want []string
		bad  bool
	}{
		{"by ID", &pbconversation.DeleteConversationsReq{ConversationIDs: []string{"recent", "missing"}}, []string{"recent", "missing"}, false},
		{"inactive for 7 days", &pbconversation.DeleteConversationsReq{NeedDeleteTime: 7}, []string{"old"}, false},
		{"nothing is inactive", &pbconversation.DeleteConversationsReq{NeedDeleteTime: 30}, nil, false},
		{"no condition", &pbconversation.DeleteConversationsReq{}, nil, true},
		{"both conditions", &pbconversation.DeleteConversationsReq{NeedDeleteTime: 7, ConversationIDs: []string{"old"}}, nil, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness()
			tt.req.OwnerUserID = "alice"
			_, err := h.DeleteConversations(convAs("alice"), tt.req)
			require.Equal(t, tt.bad, err != nil)
			if tt.bad {
				require.True(t, errs.ErrArgs.Is(err), "got %v", err)
			}
			require.Equal(t, tt.want, h.db.deleted["alice"])
		})
	}
	for _, method := range []string{"GetConversationIDs", "GetLastMessage", "DeleteUsersConversations"} {
		h := newHarness()
		h.fail[method] = errConvStub
		_, err := h.DeleteConversations(convAs("alice"), &pbconversation.DeleteConversationsReq{OwnerUserID: "alice", NeedDeleteTime: 7})
		require.ErrorIs(t, err, errConvStub, method)
		require.Empty(t, h.db.deleted)
	}
}

func TestDeleteConversations_RejectsNegativeDays(t *testing.T) {
	h := newConvHarness(t, nil)
	h.own("alice", &model.Conversation{ConversationID: "active"})
	h.msgs.latest = map[string]*sdkws.MsgData{"active": {SendTime: time.Now().UnixMilli()}}
	_, err := h.DeleteConversations(convAs("alice"), &pbconversation.DeleteConversationsReq{OwnerUserID: "alice", NeedDeleteTime: -1})
	require.True(t, errs.ErrArgs.Is(err), "got %v", err)
	require.Empty(t, h.db.deleted)
}

// ---- notifications ----

func TestConversationNotificationSender(t *testing.T) {
	h := newConvHarness(t, nil)
	ctx, sender := context.Background(), h.conversationNotificationSender
	sender.ConversationChangeNotification(ctx, "alice", []string{"a", "b"})
	sender.ConversationSetPrivateNotification(ctx, "alice", "bob", true, "a")
	sender.ConversationUnreadChangeNotification(ctx, "alice", "a", 123, 9)
	sender.ConversationDeleteNotification(ctx, "alice", []string{"a"})
	tips := h.sentTips()
	require.Len(t, tips, 4)
	requireConvTip(t, tips[0], constant.ConversationChangeNotification, "alice", "alice", map[string]any{"userID": "alice", "conversationIDList": []any{"a", "b"}})
	requireConvTip(t, tips[1], constant.ConversationPrivateChatNotification, "alice", "bob", map[string]any{"sendID": "alice", "recvID": "bob", "isPrivate": true, "conversationID": "a"})
	requireConvTip(t, tips[2], constant.ConversationUnreadNotification, "alice", "alice", map[string]any{"userID": "alice", "conversationID": "a", "hasReadSeq": 9.0, "unreadCountTime": 123.0})
	requireConvTip(t, tips[3], constant.ConversationDeleteNotification, "alice", "alice", map[string]any{"userID": "alice", "conversationIDs": []any{"a"}})
	for _, tip := range tips[:3] {
		require.EqualValues(t, constant.SingleChatType, tip.sessionType)
	}
}

// The change is already stored when the notification is sent, so a failing message service must not fail the request.
func TestSetConversations_NotificationFailureIsIgnored(t *testing.T) {
	h := newConvHarness(t, nil)
	h.fail["SendMsg"] = errConvStub
	_, err := h.SetConversations(authverify.WithTempAdmin(context.Background()), convSet([]string{"alice"}, func(r *pbconversation.ConversationReq) { r.IsPinned = wrapperspb.Bool(true) }))
	require.NoError(t, err)
	require.Len(t, h.db.upserts, 1)
	require.Len(t, h.sentTips(), 1)
}

// ---- request checks ----

func TestConversationRequestCheck(t *testing.T) {
	set := func(kind int32, userID, groupID string) *pbconversation.SetConversationsReq {
		return &pbconversation.SetConversationsReq{UserIDs: []string{"alice"}, Conversation: &pbconversation.ConversationReq{ConversationType: kind, UserID: userID, GroupID: groupID}}
	}
	list := func(userID string, page int32) *pbconversation.GetSortedConversationListReq {
		return &pbconversation.GetSortedConversationListReq{UserID: userID, Pagination: &sdkws.RequestPagination{PageNumber: page}}
	}
	for _, tt := range []struct {
		name string
		req  interface{ Check() error }
		ok   bool
	}{
		{"get", &pbconversation.GetConversationReq{OwnerUserID: "alice", ConversationID: "a"}, true},
		{"get without owner", &pbconversation.GetConversationReq{ConversationID: "a"}, false},
		{"get without ID", &pbconversation.GetConversationReq{OwnerUserID: "alice"}, false},
		{"get many without IDs", &pbconversation.GetConversationsReq{OwnerUserID: "alice"}, false},
		{"get all without owner", &pbconversation.GetAllConversationsReq{}, false},
		{"hash without owner", &pbconversation.GetUserConversationIDsHashReq{}, false},
		{"list first page", list("alice", 1), true},
		{"list page zero", list("alice", 0), false},
		{"list without user", list("", 1), false},
		{"list without pagination", &pbconversation.GetSortedConversationListReq{UserID: "alice"}, false},
		{"set single chat", set(constant.SingleChatType, "bob", ""), true},
		{"set single chat without peer", set(constant.SingleChatType, "", ""), false},
		{"set group", set(constant.ReadGroupChatType, "", "g1"), true},
		{"set group without group ID", set(constant.ReadGroupChatType, "", ""), false},
		{"set without type", set(0, "bob", ""), false},
		{"set without users", &pbconversation.SetConversationsReq{Conversation: &pbconversation.ConversationReq{ConversationType: constant.ReadGroupChatType, GroupID: "g1"}}, false},
		{"set without conversation", &pbconversation.SetConversationsReq{UserIDs: []string{"alice"}}, false},
		{"create group without group ID", &pbconversation.CreateGroupChatConversationsReq{}, false},
		{"max seq zero", &pbconversation.SetConversationMaxSeqReq{ConversationID: "a", OwnerUserID: []string{"alice"}}, true},
		{"negative max seq", &pbconversation.SetConversationMaxSeqReq{ConversationID: "a", OwnerUserID: []string{"alice"}, MaxSeq: -1}, false},
		{"message destruct limit one", &pbconversation.ClearUserConversationMsgReq{Limit: 1}, true},
		{"message destruct limit zero", &pbconversation.ClearUserConversationMsgReq{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) { require.Equal(t, tt.ok, tt.req.Check() == nil) })
	}
}
