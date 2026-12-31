package msg

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	cbapi "github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/msgprocessor"
	"github.com/openimsdk/protocol/constant"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

func revokeReq(userID, conversationID string, seq int64) *pbmsg.RevokeMsgReq {
	return &pbmsg.RevokeMsgReq{UserID: userID, ConversationID: conversationID, Seq: seq}
}

// There is no time limit on the server: the message in this test is from 2023.
func TestRevokeMsg_OwnSingleChatMessage(t *testing.T) {
	h := newReadMT(t)
	hook := h.startHook(nil)
	h.s.config.WebhooksConfig.AfterRevokeMsg = config.AfterConfig{Enable: true, Timeout: 5}
	before := time.Now().UnixMilli()
	_, err := h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtSingle, 3))
	require.NoError(t, err)

	rec := h.stored(mtSingle, 3).Revoke
	require.NotNil(t, rec)
	require.Equal(t, "alice", rec.UserID)
	require.Equal(t, "Nick alice", rec.Nickname)
	require.Equal(t, int32(constant.AppOrdinaryUsers), rec.Role)
	require.GreaterOrEqual(t, rec.Time, before)
	require.Equal(t, []string{"UpdateMsg revoke si_alice_bob:0 2", "DropCache si_alice_bob 1"}, h.store.written())

	notes := h.notifications(constant.MsgRevokeNotification)
	require.Len(t, notes, 1)
	require.Equal(t, []string{"alice", "bob"}, []string{notes[0].SendID, notes[0].RecvID})
	require.True(t, msgprocessor.Options(notes[0].Options).IsHistory())
	tips := mtTips[sdkws.RevokeMsgTips](t, notes[0])
	require.Equal(t, "alice", tips.RevokerUserID)
	require.Equal(t, "client-3", tips.ClientMsgID)
	require.Equal(t, rec.Time, tips.RevokeTime)
	require.Equal(t, int64(3), tips.Seq)
	require.Equal(t, int32(constant.SingleChatType), tips.SesstionType)
	require.Equal(t, mtSingle, tips.ConversationID)
	require.False(t, tips.IsAdminRevoke)

	calls := h.called(hook, cbapi.CallbackAfterRevokeMsgCommand)
	require.Len(t, calls, 1)
	require.Equal(t, map[string]any{"callbackCommand": cbapi.CallbackAfterRevokeMsgCommand, "conversationID": mtSingle, "seq": 3.0, "userID": "alice"}, calls[0].body)
}

func TestRevokeMsg_ContentIsHiddenFromEverybody(t *testing.T) {
	h := newMT(t)
	h.put(mtSingle, mtSingleMsg("alice", "bob", "secret"))
	_, err := h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtSingle, 1))
	require.NoError(t, err)
	for _, user := range []string{"alice", "bob"} {
		resp, err := h.s.PullMessageBySeqs(h.ctx(user), &sdkws.PullMessageBySeqsReq{UserID: user, SeqRanges: []*sdkws.SeqRange{{ConversationID: mtSingle, Begin: 1, End: 1, Num: 1}}})
		require.NoError(t, err)
		got := resp.Msgs[mtSingle].Msgs[0]
		require.Equal(t, int32(constant.MsgRevokeNotification), got.ContentType)
		require.NotContains(t, string(got.Content), "secret")
		content := mtTips[sdkws.MessageRevokedContent](t, got)
		require.Equal(t, "alice", content.RevokerID)
		require.Equal(t, "Nick alice", content.RevokerNickname)
	}
	_, err = h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtSingle, 1))
	require.True(t, servererrs.ErrMsgAlreadyRevoke.Is(err), "%v", err)
	require.Len(t, h.notifications(constant.MsgRevokeNotification), 1)
}

func TestRevokeMsg_GroupRoles(t *testing.T) {
	const former = "carol" // sent a message and left the group
	for _, tt := range []struct {
		name, user, sender string
		role               int32
		allowed            bool
	}{
		{"member, own message", "alice", "alice", constant.GroupOrdinaryUsers, true},
		{"admin, own message", "adam", "adam", constant.GroupAdmin, true},
		{"owner, own message", "olga", "olga", constant.GroupOwner, true},
		{"member, message of a member", "alice", "bob", 0, false},
		{"member, message of the owner", "alice", "olga", 0, false},
		{"member, message of a former member", "alice", former, 0, false},
		{"admin, message of a member", "adam", "bob", constant.GroupAdmin, true},
		{"admin, message of another admin", "adam", "anna", 0, false},
		{"admin, message of the owner", "adam", "olga", 0, false},
		{"admin, message of a former member", "adam", former, constant.GroupAdmin, true},
		{"owner, message of a member", "olga", "bob", constant.GroupOwner, true},
		{"owner, message of an admin", "olga", "adam", constant.GroupOwner, true},
		{"former member, own message", former, former, 0, false},
		{"former member, message of others", former, "bob", 0, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			h.put(mtGroup, mtGroupMsg(tt.sender, "x"))
			_, err := h.s.RevokeMsg(h.ctx(tt.user), revokeReq(tt.user, mtGroup, 1))
			notes := h.notifications(constant.MsgRevokeNotification)
			if !tt.allowed {
				require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
				require.Nil(t, h.stored(mtGroup, 1).Revoke)
				require.Empty(t, notes)
				return
			}
			require.NoError(t, err)
			rec := h.stored(mtGroup, 1).Revoke
			require.Equal(t, tt.user, rec.UserID)
			require.Equal(t, tt.role, rec.Role)
			require.Len(t, notes, 1)
			require.Equal(t, "g1", notes[0].RecvID)
			require.Equal(t, "g1", notes[0].GroupID)
			require.Equal(t, int32(constant.ReadGroupChatType), notes[0].SessionType)
		})
	}
}

func TestRevokeMsg_SystemAdmin(t *testing.T) {
	system := &model.MsgDataModel{SendID: "system", RecvID: "bob", SessionType: constant.NotificationChatType, ContentType: constant.OANotification}
	for _, tt := range []struct {
		name, id, actAs string
		msg             *model.MsgDataModel
		recvID          string
	}{
		{"single, on behalf of the sender", mtSingle, "alice", mtSingleMsg("alice", "bob", "x"), "bob"},
		{"group", mtGroup, "imAdmin", mtGroupMsg("olga", "x"), "g1"},
		{"notification account", "sn_bob_system", "imAdmin", system, "bob"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			h.put(tt.id, tt.msg)
			_, err := h.s.RevokeMsg(h.ctx("imAdmin"), revokeReq(tt.actAs, tt.id, 1))
			require.NoError(t, err)
			require.Equal(t, tt.actAs, h.stored(tt.id, 1).Revoke.UserID)
			notes := h.notifications(constant.MsgRevokeNotification)
			require.Len(t, notes, 1)
			require.Equal(t, []string{tt.actAs, tt.recvID}, []string{notes[0].SendID, notes[0].RecvID})
			tips := mtTips[sdkws.RevokeMsgTips](t, notes[0])
			require.True(t, tips.IsAdminRevoke)
			require.Equal(t, "imAdmin", tips.RevokerUserID)
		})
	}
}

// KNOWN ISSUE, current behavior. When the administrator revokes a single chat message under his own ID, the
// notification goes from him to the receiver only. The sender is not told and keeps seeing the message.
func TestKnownIssue_AdminRevokeDoesNotTellTheSender(t *testing.T) {
	h := newMT(t)
	h.put(mtSingle, mtSingleMsg("alice", "bob", "x"))
	_, err := h.s.RevokeMsg(h.ctx("imAdmin"), revokeReq("imAdmin", mtSingle, 1))
	require.NoError(t, err)
	notes := h.notifications(constant.MsgRevokeNotification)
	require.Len(t, notes, 1)
	require.Equal(t, []string{"imAdmin", "bob"}, []string{notes[0].SendID, notes[0].RecvID})
}

func TestRevokeMsg_InvalidRequests(t *testing.T) {
	h := newReadMT(t)
	h.world.addConv("carol", h.world.convs["alice"][mtSingle])
	for _, tt := range []struct {
		name, op string
		req      *pbmsg.RevokeMsgReq
		want     errs.CodeError
	}{
		{"no user", "alice", revokeReq("", mtSingle, 1), errs.ErrArgs},
		{"no conversation", "alice", revokeReq("alice", "", 1), errs.ErrArgs},
		{"negative seq", "alice", revokeReq("alice", mtSingle, -1), errs.ErrArgs},
		{"seq zero", "alice", revokeReq("alice", mtSingle, 0), errs.ErrRecordNotFound},
		{"seq above the maximum", "alice", revokeReq("alice", mtSingle, 6), errs.ErrRecordNotFound},
		{"under the name of somebody else", "bob", revokeReq("alice", mtSingle, 1), errs.ErrNoPermission},
		{"message of the peer", "bob", revokeReq("bob", mtSingle, 1), errs.ErrNoPermission},
		{"chat of others", "carol", revokeReq("carol", mtSingle, 1), errs.ErrNoPermission},
		{"unknown user", "ghost", revokeReq("ghost", mtSingle, 1), errs.ErrRecordNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := h.s.RevokeMsg(h.ctx(tt.op), tt.req)
			require.True(t, tt.want.Is(err), "%v", err)
			require.Empty(t, h.store.written())
		})
	}
	require.Empty(t, h.notifications(constant.MsgRevokeNotification))
}

func TestRevokeMsg_OutsideVisibleRange(t *testing.T) {
	h := newReadMT(t)
	h.store.userMin[mtKey(mtSingle, "alice")] = 3 // cleared
	_, err := h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtSingle, 1))
	require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)
	h.store.userMax[mtKey(mtSingle, "alice")] = 4
	_, err = h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtSingle, 5))
	require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)
	_, err = h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtSingle, 3))
	require.NoError(t, err)
}

func TestRevokeMsg_Failures(t *testing.T) {
	for _, op := range []string{"GetDesignateUsers", "GetMessageBySeqs", "GetGroupMemberCache", "UpdateMsg", "DropCache"} {
		t.Run(op, func(t *testing.T) {
			h := newReadMT(t)
			want := h.failWith(op)
			_, err := h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtGroup, 1))
			require.ErrorIs(t, err, want)
			require.Empty(t, h.notifications(constant.MsgRevokeNotification))
		})
	}
}

// Users can not revoke messages of a notification account. The administrator can, see TestRevokeMsg_SystemAdmin.
func TestRevokeMsg_NotificationAccountMessageByUser(t *testing.T) {
	h := newMT(t)
	h.put("sn_bob_system", &model.MsgDataModel{SendID: "system", RecvID: "bob", SessionType: constant.NotificationChatType, ContentType: constant.OANotification})
	_, err := h.s.RevokeMsg(h.ctx("bob"), revokeReq("bob", "sn_bob_system", 1))
	require.Error(t, err)
	require.Empty(t, h.store.written())
}

// KNOWN ISSUE, current behavior. A message which was deleted for everyone comes back as an empty placeholder and is
// treated like a message. A user gets "internal error" and the administrator gets success, with a revoke record for
// nothing and a notification that can not be sent. Both should get "record not found".
func TestKnownIssue_RevokeOfDeletedMessageIsNotReportedAsMissing(t *testing.T) {
	h := newReadMT(t)
	h.store.docs[mtSingle][1] = &model.MsgInfoModel{}
	_, err := h.s.RevokeMsg(h.ctx("alice"), revokeReq("alice", mtSingle, 1))
	require.True(t, errs.ErrInternalServer.Is(err), "%v", err)

	_, err = h.s.RevokeMsg(h.ctx("imAdmin"), revokeReq("alice", mtSingle, 1))
	require.NoError(t, err)
	require.NotNil(t, h.stored(mtSingle, 1).Revoke)
	require.Empty(t, h.notifications(constant.MsgRevokeNotification))
}

func modifyReq(id string, seq int64, content string) *pbmsg.ModifyMessageReq {
	return &pbmsg.ModifyMessageReq{ConversationID: id, Seq: seq, NewContent: content}
}

func TestModifyMessage_OwnSingleChatMessage(t *testing.T) {
	h := newMT(t)
	m := mtSingleMsg("alice", "bob", `{"content":"old"}`)
	m.AttachedInfo = `{"keep":{"a":1}}`
	h.put(mtSingle, m)

	req := modifyReq(mtSingle, 1, `{"content":"new"}`)
	req.OldContent = `{"content":"old"}`
	before := time.Now().UnixMilli()
	resp, err := h.s.ModifyMessage(h.ctx("alice"), req)
	require.NoError(t, err)
	require.Equal(t, int64(1), resp.ModifiedCount)
	require.GreaterOrEqual(t, resp.ModifiedTime, before)
	got := h.stored(mtSingle, 1).Msg
	require.Equal(t, `{"content":"new"}`, got.Content)
	var info struct {
		Keep         map[string]int `json:"keep"`
		LastModified struct {
			UserID        string `json:"userID"`
			ModifiedTime  int64  `json:"modifiedTime"`
			ModifiedCount int64  `json:"modifiedCount"`
		} `json:"lastModified"`
	}
	require.NoError(t, json.Unmarshal([]byte(got.AttachedInfo), &info))
	require.Equal(t, map[string]int{"a": 1}, info.Keep)
	require.Equal(t, "alice", info.LastModified.UserID)
	require.Equal(t, resp.ModifiedTime, info.LastModified.ModifiedTime)
	require.Equal(t, []string{"UpdateMsg msg si_alice_bob:0 0", "DropCache si_alice_bob 1"}, h.store.written())
	require.Equal(t, []string{"MODIFYMESSAGE:si_alice_bob:1"}, h.lock.locked)
	require.Equal(t, h.lock.locked, h.lock.unlocked)

	notes := h.notifications(constant.ModifyMessageNotification)
	require.Len(t, notes, 1)
	require.Equal(t, []string{"alice", "bob"}, []string{notes[0].SendID, notes[0].RecvID})
	tips := mtTips[sdkws.ModifyMsgTips](t, notes[0])
	require.Equal(t, mtSingle, tips.ConversationID)
	require.Equal(t, int64(1), tips.Seq)
	require.Equal(t, "client-1", tips.ClientMsgID)
	require.Equal(t, `{"content":"new"}`, tips.NewContent)
	require.Equal(t, int64(1), tips.ModifiedCount)
	require.Equal(t, "alice", tips.UserID)

	resp, err = h.s.ModifyMessage(h.ctx("alice"), modifyReq(mtSingle, 1, `{"content":"newer"}`))
	require.NoError(t, err)
	require.Equal(t, int64(2), resp.ModifiedCount)
}

func TestModifyMessage_Refused(t *testing.T) {
	deleted := mtSingleMsg("alice", "bob", "gone")
	deleted.Status = constant.MsgStatusHasDeleted
	for _, tt := range []struct {
		name, op string
		change   func(h *mtHarness, req *pbmsg.ModifyMessageReq)
		want     errs.CodeError
	}{
		{"old content does not match", "alice", func(_ *mtHarness, r *pbmsg.ModifyMessageReq) { r.OldContent = "other" }, errs.ErrArgs},
		{"nothing changes", "alice", func(_ *mtHarness, r *pbmsg.ModifyMessageReq) { r.NewContent = "old" }, errs.ErrArgs},
		{"unknown seq", "alice", func(_ *mtHarness, r *pbmsg.ModifyMessageReq) { r.Seq = 9 }, errs.ErrRecordNotFound},
		{"deleted", "alice", func(h *mtHarness, _ *pbmsg.ModifyMessageReq) { h.store.docs[mtSingle][1].Msg = deleted }, errs.ErrRecordNotFound},
		{"deleted by the user himself", "alice", func(h *mtHarness, _ *pbmsg.ModifyMessageReq) {
			h.store.docs[mtSingle][1].DelList = []string{"alice"}
		}, errs.ErrRecordNotFound},
		{"revoked", "alice", func(h *mtHarness, _ *pbmsg.ModifyMessageReq) {
			h.store.docs[mtSingle][1].Revoke = &model.RevokeModel{UserID: "alice"}
		}, servererrs.ErrMsgAlreadyRevoke},
		{"message of the peer", "bob", func(*mtHarness, *pbmsg.ModifyMessageReq) {}, errs.ErrNoPermission},
		{"stranger", "carol", func(*mtHarness, *pbmsg.ModifyMessageReq) {}, errs.ErrNoPermission},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			h.put(mtSingle, mtSingleMsg("alice", "bob", "old"))
			req := modifyReq(mtSingle, 1, "new")
			tt.change(h, req)
			_, err := h.s.ModifyMessage(h.ctx(tt.op), req)
			require.True(t, tt.want.Is(err), "%v", err)
			require.Empty(t, h.store.written())
			require.Empty(t, h.notifications(constant.ModifyMessageNotification))
			require.Len(t, h.lock.unlocked, 1)
		})
	}
}

func TestModifyMessage_GroupRoles(t *testing.T) {
	for _, tt := range []struct {
		name, user, sender string
		want               errs.CodeError
	}{
		{"own message", "alice", "alice", nil},
		{"member, message of a member", "alice", "bob", errs.ErrNoPermission},
		{"admin, message of a member", "adam", "bob", nil},
		{"member, message of a former member", "alice", "carol", errs.ErrNoPermission},
		{"admin, message of another admin", "adam", "anna", errs.ErrNoPermission},
		{"admin, message of the owner", "adam", "olga", errs.ErrNoPermission},
		{"admin, message of a former member", "adam", "carol", nil},
		{"owner, message of an admin", "olga", "adam", nil},
		{"former member, own message", "carol", "carol", errs.ErrNoPermission},
		{"system admin", "imAdmin", "olga", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			h.put(mtGroup, mtGroupMsg(tt.sender, "old"))
			_, err := h.s.ModifyMessage(h.ctx(tt.user), modifyReq(mtGroup, 1, "new"))
			if tt.want != nil {
				require.True(t, tt.want.Is(err), "%v", err)
				require.Equal(t, "old", h.stored(mtGroup, 1).Msg.Content)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "new", h.stored(mtGroup, 1).Msg.Content)
			if tt.user == tt.sender || tt.user == "imAdmin" {
				notes := h.notifications(constant.ModifyMessageNotification)
				require.Len(t, notes, 1)
				require.Equal(t, []string{tt.sender, "g1"}, []string{notes[0].SendID, notes[0].RecvID})
			}
		})
	}
}

// KNOWN ISSUE, current behavior. The notification is sent in the name of the author while the request belongs to the
// group admin, so the send check refuses it. The message is changed, but no client learns about it.
func TestKnownIssue_ModifyByGroupAdminNotifiesNobody(t *testing.T) {
	h := newMT(t)
	h.put(mtGroup, mtGroupMsg("bob", "old"))
	_, err := h.s.ModifyMessage(h.ctx("adam"), modifyReq(mtGroup, 1, "new"))
	require.NoError(t, err)
	require.Equal(t, "new", h.stored(mtGroup, 1).Msg.Content)
	require.Empty(t, h.notifications(constant.ModifyMessageNotification))
}

// Notifications of the group have only a receiver, not a group ID.
func TestModifyMessage_GroupIDFromReceiver(t *testing.T) {
	h := newMT(t)
	m := mtGroupMsg("alice", "old")
	m.GroupID, m.RecvID = "", "g1"
	h.put(mtGroup, m)
	_, err := h.s.ModifyMessage(h.ctx("alice"), modifyReq(mtGroup, 1, "new"))
	require.NoError(t, err)
	require.Equal(t, "new", h.stored(mtGroup, 1).Msg.Content)
}

func TestModifyMessage_DismissedGroup(t *testing.T) {
	h := newMT(t)
	h.put(mtGroup, mtGroupMsg("alice", "old"))
	h.world.groups["g1"].Status = constant.GroupStatusDismissed
	_, err := h.s.ModifyMessage(h.ctx("alice"), modifyReq(mtGroup, 1, "new"))
	require.True(t, servererrs.ErrDismissedAlready.Is(err), "%v", err)
	require.Empty(t, h.store.written())
}

func TestModifyMessage_AttachedInfo(t *testing.T) {
	for _, tt := range []struct {
		name, info string
		count      int64 // 0: refused
	}{
		{"empty", "", 1},
		{"null", "null", 1},
		{"empty object", "{}", 1},
		{"not JSON", "oops", 1},
		{"modified before", `{"lastModified":{"modifiedCount":4}}`, 5},
		{"modified before without a count", `{"lastModified":{}}`, 2},
		{"broken modification record", `{"lastModified":"x"}`, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			m := mtSingleMsg("alice", "bob", "old")
			m.AttachedInfo = tt.info
			h.put(mtSingle, m)
			resp, err := h.s.ModifyMessage(h.ctx("alice"), modifyReq(mtSingle, 1, "new"))
			if tt.count == 0 {
				require.Error(t, err)
				require.Empty(t, h.store.written())
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.count, resp.ModifiedCount)
		})
	}
}

func TestModifyMessage_Failures(t *testing.T) {
	for _, op := range []string{"Lock", "GetMessageBySeqs", "GetGroupInfoCache", "GetGroupMemberCache", "UpdateMsg", "DropCache"} {
		t.Run(op, func(t *testing.T) {
			h := newMT(t)
			h.put(mtGroup, mtGroupMsg("alice", "old"))
			want := h.failWith(op)
			_, err := h.s.ModifyMessage(h.ctx("alice"), modifyReq(mtGroup, 1, "new"))
			require.ErrorIs(t, err, want)
			require.Empty(t, h.notifications(constant.ModifyMessageNotification))
			require.Equal(t, h.lock.locked, h.lock.unlocked)
			if op == "Lock" {
				require.Empty(t, h.lock.locked)
				require.Equal(t, "old", h.stored(mtGroup, 1).Msg.Content)
			}
		})
	}
}
