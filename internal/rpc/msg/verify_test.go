package msg

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/msgprocessor"
	"github.com/openimsdk/protocol/constant"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

var userContentTypes = []int32{
	constant.Text, constant.Picture, constant.Voice, constant.Video, constant.File, constant.AtText, constant.Merger, constant.Card,
	constant.Location, constant.Custom, constant.Quote, constant.AdvancedText, constant.MarkdownText, constant.CustomNotTriggerConversation, constant.CustomOnlineOnly,
}

func TestSendMsg_EveryContentTypeKeepsContentAndOptions(t *testing.T) {
	for name, newReq := range map[string]func() *pbmsg.SendMsgReq{
		"single": func() *pbmsg.SendMsgReq { return singleReq("alice", "bob") },
		"group":  func() *pbmsg.SendMsgReq { return groupReq("alice") },
	} {
		t.Run(name, func(t *testing.T) {
			for _, contentType := range userContentTypes {
				h := newMT(t)
				req := newReq()
				req.MsgData.ContentType = contentType
				req.MsgData.Options = map[string]bool{constant.IsOfflinePush: false, constant.IsUnreadCount: true}
				req.MsgData.Ex = "extra"
				_, err := h.s.SendMsg(h.ctx("alice"), req)
				require.NoError(t, err, contentType)
				queued := h.store.queuedMsgs()
				require.Len(t, queued, 1, contentType)
				require.Equal(t, contentType, queued[0].msg.ContentType)
				require.Equal(t, `{"content":"hi"}`, string(queued[0].msg.Content))
				require.Equal(t, map[string]bool{constant.IsOfflinePush: false, constant.IsUnreadCount: true}, queued[0].msg.Options)
				require.Equal(t, "extra", queued[0].msg.Ex)
			}
		})
	}
}

func TestSendMsg_WriteGroupSessionIsNotSupported(t *testing.T) {
	h := newMT(t)
	req := groupReq("alice")
	req.MsgData.SessionType = constant.WriteGroupChatType
	_, err := h.s.SendMsg(h.ctx("alice"), req)
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	require.Empty(t, h.store.queuedMsgs())
}

func TestSendMsg_NotificationAccountSession(t *testing.T) {
	newReq := func() *pbmsg.SendMsgReq {
		return &pbmsg.SendMsgReq{MsgData: &sdkws.MsgData{SendID: "system", RecvID: "bob", ClientMsgID: "c1",
			SessionType: constant.NotificationChatType, ContentType: constant.OANotification, Content: []byte("{}")}}
	}
	h := newMT(t)
	h.world.blacks["bob"] = "system" // a notification account can not be blocked
	resp, err := h.s.SendMsg(h.ctx("imAdmin"), newReq())
	require.NoError(t, err)
	queued := h.store.queuedMsgs()
	require.Len(t, queued, 1)
	require.Equal(t, "bob_system", queued[0].key)
	require.Equal(t, "c1", resp.ClientMsgID)
	require.Equal(t, queued[0].msg.ServerMsgID, resp.ServerMsgID)
	require.Equal(t, queued[0].msg.SendTime, resp.SendTime)

	want := h.failWith("SendMessage")
	resp, err = h.s.SendMsg(h.ctx("imAdmin"), newReq())
	require.ErrorIs(t, err, want)
	require.Nil(t, resp)

	_, err = h.s.SendMsg(h.ctx("alice"), newReq())
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
}

func TestMessageVerification_WhoSkipsTheChecks(t *testing.T) {
	for _, tt := range []struct {
		name  string
		setup func(w *mtWorld)
		req   *pbmsg.SendMsgReq
		want  errs.CodeError
	}{
		{"system admin writes to a user who blocked him", func(w *mtWorld) { w.blacks["bob"] = "imAdmin" }, singleReq("imAdmin", "bob"), nil},
		{"app admin account writes to a user who blocked him", func(w *mtWorld) {
			w.blacks["bob"] = "carol"
			w.users["carol"].AppMangerLevel = constant.AppAdmin
		}, singleReq("carol", "bob"), nil},
		{"ordinary account does not skip", func(w *mtWorld) { w.blacks["bob"] = "carol" }, singleReq("carol", "bob"), servererrs.ErrBlockedByPeer},
		{"system admin is not a group member", func(*mtWorld) {}, groupReq("imAdmin"), nil},
		{"system admin in a muted group", func(w *mtWorld) { w.groups["g1"].Status = constant.GroupStatusMuted }, groupReq("imAdmin"), nil},
		{"system admin in a dismissed group", func(w *mtWorld) { w.groups["g1"].Status = constant.GroupStatusDismissed }, groupReq("imAdmin"), servererrs.ErrDismissedAlready},
		{"super group has no member check", func(w *mtWorld) { w.groups["g1"].GroupType = constant.SuperGroup }, groupReq("carol"), nil},
		{"admin who is muted himself", func(w *mtWorld) {
			w.members["g1"]["adam"].MuteEndTime = time.Now().Add(time.Hour).UnixMilli()
		}, groupReq("adam"), servererrs.ErrMutedInGroup},
		{"owner is never muted", func(w *mtWorld) {
			w.members["g1"]["olga"].MuteEndTime = time.Now().Add(time.Hour).UnixMilli()
		}, groupReq("olga"), nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			tt.setup(h.world)
			req := proto.Clone(tt.req).(*pbmsg.SendMsgReq)
			_, err := h.s.SendMsg(h.ctx(req.MsgData.SendID), req)
			if tt.want == nil {
				require.NoError(t, err)
				require.Len(t, h.store.queuedMsgs(), 1)
				return
			}
			require.True(t, tt.want.Is(err), "%v", err)
			require.Empty(t, h.store.queuedMsgs())
		})
	}
}

// The server itself sends notifications as the user who acted, so they must pass even if that user could not chat.
func TestMessageVerification_Notifications(t *testing.T) {
	h := newMT(t)
	h.world.blacks["bob"] = "alice"
	req := singleReq("alice", "bob")
	req.MsgData.ContentType = constant.FriendApplicationNotification
	req.MsgData.Options = msgprocessor.NewOptions()
	_, err := h.s.SendMsg(h.ctx("alice"), req)
	require.NoError(t, err)

	req = groupReq("carol") // has just left the group
	req.MsgData.ContentType = constant.MemberQuitNotification
	_, err = h.s.SendMsg(h.ctx("carol"), req)
	require.NoError(t, err)
	require.Len(t, h.store.queuedMsgs(), 2)

	h.world.groups["g1"].Status = constant.GroupStatusDismissed
	req = groupReq("olga")
	req.MsgData.ContentType = constant.GroupDismissedNotification
	_, err = h.s.SendMsg(h.ctx("olga"), req)
	require.NoError(t, err)
	require.Len(t, h.store.queuedMsgs(), 3)

	req.MsgData.ContentType = constant.GroupInfoSetNotification
	_, err = h.s.SendMsg(h.ctx("olga"), req)
	require.True(t, servererrs.ErrDismissedAlready.Is(err), "%v", err)
	require.Len(t, h.store.queuedMsgs(), 3)
}

func TestSendMsg_StopsWhenADependencyFails(t *testing.T) {
	for _, tt := range []struct{ op, session string }{
		{"GetDesignateUsers", "single"},
		{"IsBlack", "single"},
		{"IsFriend", "single"},
		{"GetGlobalRecvMessageOpt", "single"},
		{"GetConversation", "single"},
		{"GetGroupInfoCache", "group"},
		{"GetGroupMemberUserIDs", "group"},
		{"GetGroupMemberCache", "group"},
	} {
		t.Run(tt.op, func(t *testing.T) {
			h := newMT(t)
			h.s.config.RpcConfig.FriendVerify = true
			h.world.friends["bob"] = "alice"
			req := singleReq("alice", "bob")
			if tt.session == "group" {
				req = groupReq("alice")
			}
			want := h.failWith(tt.op)
			_, err := h.s.SendMsg(h.ctx("alice"), req)
			require.ErrorIs(t, err, want)
			require.Empty(t, h.store.queuedMsgs())
		})
	}
}

func TestSendMsg_UnknownSenderOrGroup(t *testing.T) {
	h := newMT(t)
	_, err := h.s.SendMsg(h.ctx("ghost"), singleReq("ghost", "bob"))
	require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)

	req := groupReq("alice")
	req.MsgData.GroupID = "nope"
	_, err = h.s.SendMsg(h.ctx("alice"), req)
	require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)

	// The member list still has alice, but her record is already gone.
	h.store.set("GetGroupMemberCache", errs.ErrRecordNotFound.Wrap())
	_, err = h.s.SendMsg(h.ctx("alice"), groupReq("alice"))
	require.True(t, servererrs.ErrNotInGroupYet.Is(err), "%v", err)
	require.Empty(t, h.store.queuedMsgs())
}

// A receiver who refuses messages still gets read receipts.
func TestModifyMessageByUserMessageReceiveOpt_ReadReceiptIsNotRefused(t *testing.T) {
	h := newMT(t)
	h.world.convs["bob"][mtSingle].RecvMsgOpt = constant.NotReceiveMessage
	req := singleReq("alice", "bob")
	send, err := h.s.modifyMessageByUserMessageReceiveOpt(h.ctx("bob"), "bob", mtSingle, constant.SingleChatType, req)
	require.NoError(t, err)
	require.False(t, send)

	req.MsgData.ContentType = constant.HasReadReceipt
	send, err = h.s.modifyMessageByUserMessageReceiveOpt(h.ctx("bob"), "bob", mtSingle, constant.SingleChatType, req)
	require.NoError(t, err)
	require.True(t, send)
}

func TestSendMsg_ConversationRefusalAlsoAppliesWhenGloballyMuted(t *testing.T) {
	h := newMT(t)
	h.world.globalOpt["bob"] = constant.ReceiveNotNotifyMessage
	h.world.convs["bob"][mtSingle].RecvMsgOpt = constant.NotReceiveMessage
	_, err := h.s.SendMsg(h.ctx("alice"), singleReq("alice", "bob"))
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	require.Empty(t, h.store.queuedMsgs())

	h.world.convs["bob"][mtSingle].RecvMsgOpt = constant.ReceiveMessage
	_, err = h.s.SendMsg(h.ctx("alice"), singleReq("alice", "bob"))
	require.NoError(t, err)
	delete(h.world.convs["bob"], mtSingle) // the first message
	_, err = h.s.SendMsg(h.ctx("alice"), singleReq("alice", "bob"))
	require.NoError(t, err)
	queued := h.store.queuedMsgs()
	require.Len(t, queued, 2)
	for _, q := range queued {
		require.False(t, msgprocessor.Options(q.msg.Options).IsOfflinePush(), "still muted")
	}
}

// The sender controls the options, but only notifications may go to the notification conversation.
func TestSendMsg_NotificationOptionOfOrdinaryMessageIsIgnored(t *testing.T) {
	asNotification := func(req *pbmsg.SendMsgReq) *pbmsg.SendMsgReq {
		req.MsgData.Options = map[string]bool{constant.IsNotNotification: false}
		return req
	}
	h := newMT(t)
	h.world.globalOpt["bob"] = constant.NotReceiveMessage
	_, err := h.s.SendMsg(h.ctx("alice"), asNotification(singleReq("alice", "bob")))
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	require.Empty(t, h.store.queuedMsgs())

	h.world.globalOpt["bob"] = constant.ReceiveMessage
	for id, req := range map[string]*pbmsg.SendMsgReq{mtSingle: singleReq("alice", "bob"), mtGroup: groupReq("alice")} {
		_, err = h.s.SendMsg(h.ctx("alice"), asNotification(req))
		require.NoError(t, err)
		queued := h.store.queuedMsgs()
		require.Equal(t, id, msgprocessor.GetConversationIDByMsg(queued[len(queued)-1].msg))
	}

	req := asNotification(singleReq("alice", "bob"))
	req.MsgData.ContentType = constant.BusinessNotification
	_, err = h.s.SendMsg(h.ctx("imAdmin"), req)
	require.NoError(t, err)
	queued := h.store.queuedMsgs()
	require.Equal(t, "n_alice_bob", msgprocessor.GetConversationIDByMsg(queued[len(queued)-1].msg))
}

func TestEncapsulateMsgData_SwitchesByContentType(t *testing.T) {
	off := func(keys ...string) map[string]bool {
		res := map[string]bool{"custom": true}
		for _, k := range keys {
			res[k] = false
		}
		return res
	}
	for _, tt := range []struct {
		name        string
		contentType int32
		want        map[string]bool
	}{
		{"text", constant.Text, off()},
		{"unknown type", 999, off()},
		{"revoke", constant.Revoke, off(constant.IsUnreadCount, constant.IsOfflinePush)},
		{"read receipt", constant.HasReadReceipt, off(constant.IsConversationUpdate, constant.IsSenderConversationUpdate, constant.IsUnreadCount, constant.IsOfflinePush)},
		{"typing", constant.Typing, off(constant.IsHistory, constant.IsPersistent, constant.IsSenderSync, constant.IsConversationUpdate,
			constant.IsSenderConversationUpdate, constant.IsUnreadCount, constant.IsOfflinePush)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := &sdkws.MsgData{SendID: "alice", ContentType: tt.contentType, Options: map[string]bool{"custom": true}}
			newMT(t).s.encapsulateMsgData(data)
			require.Equal(t, tt.want, data.Options)
		})
	}
}

func TestEncapsulateMsgData_IDAndTime(t *testing.T) {
	s := newMT(t).s
	before := time.Now().UnixMilli()
	data := &sdkws.MsgData{SendID: "alice", ServerMsgID: "chosen by the client"}
	s.encapsulateMsgData(data)
	require.Len(t, data.ServerMsgID, 32)
	require.GreaterOrEqual(t, data.SendTime, before)
	require.LessOrEqual(t, data.SendTime, time.Now().UnixMilli())

	// Imported messages keep their time.
	data = &sdkws.MsgData{SendID: "alice", SendTime: mtNow}
	s.encapsulateMsgData(data)
	require.Equal(t, mtNow, data.SendTime)
}

func TestGetMsgID_IsUnique(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := GetMsgID("alice")
		require.False(t, seen[id])
		seen[id] = true
	}
}

// An empty map is nil after it went over the wire.
func TestSendMsg_TypingWithoutOptionsIsNotStored(t *testing.T) {
	h := newMT(t)
	req := singleReq("alice", "bob")
	req.MsgData.ContentType = constant.Typing
	_, err := h.s.SendMsg(h.ctx("alice"), req)
	require.NoError(t, err)
	opts := msgprocessor.Options(h.store.queuedMsgs()[0].msg.Options)
	require.False(t, opts.IsHistory())
	require.False(t, opts.IsPersistent())
	require.False(t, opts.IsUnreadCount())
	require.False(t, opts.IsOfflinePush())
}

func TestSendSimpleMsg(t *testing.T) {
	h := newMT(t)
	req := &pbmsg.SendSimpleMsgReq{MsgData: singleReq("alice", "bob").MsgData}
	req.MsgData.SenderNickname = "someone else"
	resp, err := h.s.SendSimpleMsg(h.ctx("alice"), req)
	require.NoError(t, err)
	queued := h.store.queuedMsgs()
	require.Len(t, queued, 1)
	require.Equal(t, "Nick alice", queued[0].msg.SenderNickname)
	require.Equal(t, "alice.png", queued[0].msg.SenderFaceURL)
	require.Equal(t, queued[0].msg.ServerMsgID, resp.ServerMsgID)
	require.Equal(t, "client-1", resp.ClientMsgID)
	require.Equal(t, queued[0].msg.SendTime, resp.SendTime)
	require.Nil(t, resp.Modify)
}

func TestSendSimpleMsg_Refused(t *testing.T) {
	h := newMT(t)
	_, err := h.s.SendSimpleMsg(h.ctx("alice"), &pbmsg.SendSimpleMsgReq{})
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	_, err = h.s.SendSimpleMsg(h.ctx("ghost"), &pbmsg.SendSimpleMsgReq{MsgData: singleReq("ghost", "bob").MsgData})
	require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)
	_, err = h.s.SendSimpleMsg(h.ctx("carol"), &pbmsg.SendSimpleMsgReq{MsgData: singleReq("alice", "bob").MsgData})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	want := h.failWith("SendMessage")
	_, err = h.s.SendSimpleMsg(h.ctx("alice"), &pbmsg.SendSimpleMsgReq{MsgData: singleReq("alice", "bob").MsgData})
	require.ErrorIs(t, err, want)
	require.Empty(t, h.store.queuedMsgs())
}

func atMsg(userIDs ...string) *sdkws.MsgData {
	m := groupReq("alice").MsgData
	m.ContentType = constant.AtText
	m.AtUserIDList = userIDs
	return m
}

func TestSetConversationAtInfo(t *testing.T) {
	type mark struct {
		atType int32
		users  []string
	}
	for _, tt := range []struct {
		name string
		at   []string
		want []mark
	}{
		{"one member", []string{"bob"}, []mark{{constant.AtMe, []string{"bob"}}}},
		{"people outside the group are left out", []string{"bob", "carol"}, []mark{{constant.AtMe, []string{"bob"}}}},
		{"nobody in the group", []string{"carol"}, nil},
		{"empty list", nil, nil},
		{"everyone", []string{constant.AtAllString}, []mark{{constant.AtAll, []string{"bob", "olga", "adam", "anna"}}}},
		{"everyone and one member", []string{constant.AtAllString, "bob"}, []mark{
			{constant.AtAllAtMe, []string{"bob"}}, {constant.AtAll, []string{"olga", "adam", "anna"}}}},
		{"everyone and an outsider", []string{constant.AtAllString, "carol"}, []mark{{constant.AtAll, []string{"bob", "olga", "adam", "anna"}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			h.world.atOpen = true
			h.s.setConversationAtInfo(h.ctx("alice"), atMsg(tt.at...))
			require.Len(t, h.world.atCalls, len(tt.want))
			for i, want := range tt.want {
				call := h.world.atCalls[i]
				require.ElementsMatch(t, want.users, call.UserIDs)
				require.Equal(t, want.atType, call.Conversation.GroupAtType.GetValue())
				require.Equal(t, mtGroup, call.Conversation.ConversationID)
				require.Equal(t, int32(constant.ReadGroupChatType), call.Conversation.ConversationType)
				require.Equal(t, "g1", call.Conversation.GroupID)
			}
		})
	}
}

func TestSetConversationAtInfo_Failures(t *testing.T) {
	h := newMT(t)
	h.world.atOpen = true
	h.failWith("GetGroupMemberUserIDs")
	h.s.setConversationAtInfo(h.ctx("alice"), atMsg("bob"))
	require.Empty(t, h.world.atCalls)

	h.store.set("GetGroupMemberUserIDs", nil)
	h.failWith("SetConversations") // the others are still marked
	h.s.setConversationAtInfo(h.ctx("alice"), atMsg(constant.AtAllString, "bob"))
	require.Len(t, h.world.atCalls, 2)

	h.s.conversationClient = nil // a panic must not take the process down
	require.NotPanics(t, func() { h.s.setConversationAtInfo(h.ctx("alice"), atMsg("bob")) })
}

func TestSendMsg_OnlyAtTextMarksConversations(t *testing.T) {
	h := newMT(t)
	h.world.atOpen = true
	h.world.atSignal = make(chan struct{}, 4)
	_, err := h.s.SendMsg(h.ctx("alice"), &pbmsg.SendMsgReq{MsgData: atMsg("bob")})
	require.NoError(t, err)
	select {
	case <-h.world.atSignal:
	case <-time.After(5 * time.Second):
		t.Fatal("conversation was not marked")
	}
	req := groupReq("alice") // plain text with a list
	req.MsgData.AtUserIDList = []string{"bob"}
	_, err = h.s.SendMsg(h.ctx("alice"), req)
	require.NoError(t, err)
	select {
	case <-h.world.atSignal:
		t.Fatal("plain text must not mark conversations")
	case <-time.After(30 * time.Millisecond):
	}
}

// KNOWN ISSUE, current behavior. The background context has neither a user nor admin rights, so the conversation
// service refuses to mark anybody, and "somebody mentioned you" is never saved. It should use WithTempAdmin like the
// check of the receive option does.
func TestKnownIssue_MentionIsNotSavedForLackOfPermission(t *testing.T) {
	h := newMT(t)
	h.world.atSignal = make(chan struct{}, 4)
	s := h.s
	// The member list normally comes from the cache which the send check filled, here every call reaches the service.
	open := mtGroupRPC{w: newMTWorld(&mtFail{errs: map[string]error{}})}
	open.w.atOpen = true
	s.GroupLocalCache = newMTGroupCache(open)
	s.setConversationAtInfo(h.ctx("alice"), atMsg("bob"))
	require.Len(t, h.world.atSignal, 1, "the service was asked")
	require.Empty(t, h.world.atCalls, "and refused")
}
