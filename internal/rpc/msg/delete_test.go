package msg

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	pbconv "github.com/openimsdk/protocol/conversation"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// access_test.go covers who may delete for everyone. These tests cover what is deleted and who is told.

func TestDeleteMsgs_ForSelf(t *testing.T) {
	for _, tt := range []struct {
		name  string
		opt   *pbmsg.DeleteSyncOpt
		notes int
	}{{"no option", nil, 0}, {"no sync", &pbmsg.DeleteSyncOpt{}, 0}, {"sync own devices", &pbmsg.DeleteSyncOpt{IsSyncSelf: true}, 1}} {
		t.Run(tt.name, func(t *testing.T) {
			h := newReadMT(t)
			_, err := h.s.DeleteMsgs(h.ctx("bob"), &pbmsg.DeleteMsgsReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{1, 2}, DeleteSyncOpt: tt.opt})
			require.NoError(t, err)
			require.Equal(t, []string{"DeleteForUser si_alice_bob/1", "DeleteForUser si_alice_bob/2", "DropCache si_alice_bob 2"}, h.store.written())

			for user, status := range map[string]int32{"bob": constant.MsgDeleted, "alice": 0} {
				resp, err := h.s.PullMessageBySeqs(h.ctx(user), &sdkws.PullMessageBySeqsReq{UserID: user,
					SeqRanges: []*sdkws.SeqRange{{ConversationID: mtSingle, Begin: 1, End: 1, Num: 1}}})
				require.NoError(t, err)
				require.Equal(t, status, resp.Msgs[mtSingle].Msgs[0].Status, user)
				require.Equal(t, user == "bob", len(resp.Msgs[mtSingle].Msgs[0].Content) == 0, user)
			}

			notes := h.notifications(constant.DeleteMsgsNotification)
			require.Len(t, notes, tt.notes)
			if tt.notes > 0 {
				require.Equal(t, []string{"bob", "bob"}, []string{notes[0].SendID, notes[0].RecvID})
				tips := mtTips[sdkws.DeleteMsgsTips](t, notes[0])
				require.Equal(t, "bob", tips.UserID)
				require.Equal(t, mtSingle, tips.ConversationID)
				require.Equal(t, []int64{1, 2}, tips.Seqs)
			}
		})
	}
}

func TestDeleteMsgs_ForEveryoneTellsTheOthers(t *testing.T) {
	for _, tt := range []struct {
		name, user, id, recvID string
		sessionType            int32
	}{
		{"single", "bob", mtSingle, "alice", constant.SingleChatType},
		{"group", "olga", mtGroup, "g1", constant.ReadGroupChatType},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newReadMT(t)
			_, err := h.s.DeleteMsgs(h.ctx(tt.user), &pbmsg.DeleteMsgsReq{UserID: tt.user, ConversationID: tt.id, Seqs: []int64{1},
				DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: true, IsSyncSelf: true}})
			require.NoError(t, err)
			require.Nil(t, h.stored(tt.id, 1).Msg)
			require.NotNil(t, h.stored(tt.id, 2).Msg)
			require.Equal(t, []string{"DeleteForAll " + tt.id + "/1", "DropCache " + tt.id + " 1"}, h.store.written())
			notes := h.notifications(constant.DeleteMsgsNotification)
			require.Len(t, notes, 1)
			require.Equal(t, []string{tt.user, tt.recvID}, []string{notes[0].SendID, notes[0].RecvID})
			require.Equal(t, tt.sessionType, notes[0].SessionType)
			require.Equal(t, []int64{1}, mtTips[sdkws.DeleteMsgsTips](t, notes[0]).Seqs)
		})
	}
}

// Messages are stored in documents of 100.
func TestDeleteMsgs_AcrossDocuments(t *testing.T) {
	h := newMT(t)
	for i := 0; i < 102; i++ {
		h.put(mtSingle, mtSingleMsg("alice", "bob", "m"))
	}
	_, err := h.s.DeleteMsgs(h.ctx("bob"), &pbmsg.DeleteMsgsReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{100, 101}, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: true}})
	require.NoError(t, err)
	for seq, deleted := range map[int64]bool{99: false, 100: true, 101: true, 102: false} {
		require.Equal(t, deleted, h.stored(mtSingle, seq).Msg == nil, seq)
	}
}

func TestDeleteMsgs_Failures(t *testing.T) {
	h := newReadMT(t)
	req := func(everyone bool) *pbmsg.DeleteMsgsReq {
		return &pbmsg.DeleteMsgsReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{1}, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: everyone, IsSyncSelf: true}}
	}
	for op, everyone := range map[string]bool{"DeleteForUser": false, "DeleteForAll": true} {
		want := h.failWith(op)
		_, err := h.s.DeleteMsgs(h.ctx("bob"), req(everyone))
		require.ErrorIs(t, err, want)
		_, err = h.s.DeleteMsgs(h.ctx("alice"), req(everyone))
		require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	}
	require.Empty(t, h.store.written())
	require.Empty(t, h.notifications(constant.DeleteMsgsNotification))
}

// KNOWN ISSUE, current behavior. The conversation is loaded after the messages were deleted. If the user has no
// conversation record, the messages are gone for good, but the request fails and nobody is told. The record should
// be loaded first.
func TestKnownIssue_DeleteForEveryoneWithoutConversationIsHalfDone(t *testing.T) {
	h := newReadMT(t)
	delete(h.world.convs["bob"], mtSingle)
	_, err := h.s.DeleteMsgs(h.ctx("bob"), &pbmsg.DeleteMsgsReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{1}, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: true}})
	require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)
	require.Nil(t, h.stored(mtSingle, 1).Msg)
	require.Empty(t, h.notifications(constant.DeleteMsgsNotification))
}

func TestDeleteMsgPhysicalBySeq(t *testing.T) {
	h := newReadMT(t)
	req := &pbmsg.DeleteMsgPhysicalBySeqReq{ConversationID: mtSingle, Seqs: []int64{2}}
	_, err := h.s.DeleteMsgPhysicalBySeq(h.ctx("alice"), req)
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	want := h.failWith("DeleteForAll")
	_, err = h.s.DeleteMsgPhysicalBySeq(h.ctx("imAdmin"), req)
	require.ErrorIs(t, err, want)
	require.NotNil(t, h.stored(mtSingle, 2).Msg)

	h.store.set("DeleteForAll", nil)
	_, err = h.s.DeleteMsgPhysicalBySeq(h.ctx("imAdmin"), req)
	require.NoError(t, err)
	require.Nil(t, h.stored(mtSingle, 2).Msg)
	require.NotNil(t, h.stored(mtSingle, 1).Msg)
	require.Empty(t, h.notifications(constant.DeleteMsgsNotification))
}

func TestClearConversationsMsg_ForSelf(t *testing.T) {
	for _, syncSelf := range []bool{false, true} {
		t.Run(fmt.Sprint("sync own devices ", syncSelf), func(t *testing.T) {
			h := newReadMT(t)
			_, err := h.s.ClearConversationsMsg(h.ctx("bob"), &pbmsg.ClearConversationsMsgReq{UserID: "bob",
				ConversationIDs: []string{mtSingle, "si_bob_unknown"}, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncSelf: syncSelf}})
			require.NoError(t, err)
			require.Equal(t, []string{"SetUserMinSeqs bob map[si_alice_bob:6]", "SetUserReadSeqs bob map[si_alice_bob:5]"}, h.store.written())
			require.Len(t, h.world.minSeqs, 1)
			require.Equal(t, mtSingle, h.world.minSeqs[0].ConversationID)
			require.Equal(t, []string{"bob"}, h.world.minSeqs[0].OwnerUserID)
			require.Equal(t, int64(6), h.world.minSeqs[0].MinSeq)

			h.put(mtSingle, mtSingleMsg("alice", "bob", "after"))
			for user, count := range map[string]int{"bob": 1, "alice": 6} {
				resp, err := h.s.PullMessageBySeqs(h.ctx(user), &sdkws.PullMessageBySeqsReq{UserID: user,
					SeqRanges: []*sdkws.SeqRange{{ConversationID: mtSingle, Begin: 1, End: 6, Num: 10}}})
				require.NoError(t, err)
				require.Len(t, resp.Msgs[mtSingle].Msgs, count, user)
			}

			notes := h.notifications(constant.ClearConversationNotification)
			if !syncSelf {
				require.Empty(t, notes)
				return
			}
			require.Len(t, notes, 1)
			require.Equal(t, []string{"bob", "bob"}, []string{notes[0].SendID, notes[0].RecvID})
			tips := mtTips[sdkws.ClearConversationTips](t, notes[0])
			require.Equal(t, "bob", tips.UserID)
			require.Equal(t, []string{mtSingle}, tips.ConversationIDs)
		})
	}
}

func TestClearConversationsMsg_ForEveryoneTellsTheOthers(t *testing.T) {
	h := newReadMT(t)
	_, err := h.s.ClearConversationsMsg(h.ctx("olga"), &pbmsg.ClearConversationsMsgReq{UserID: "olga", ConversationIDs: []string{mtGroup}, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: true}})
	require.NoError(t, err)
	_, err = h.s.ClearConversationsMsg(h.ctx("alice"), &pbmsg.ClearConversationsMsgReq{UserID: "alice", ConversationIDs: []string{mtSingle}, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: true}})
	require.NoError(t, err)
	require.Equal(t, []string{"SetMinSeqs map[sg_g1:4]", "SetUserReadSeqs olga map[sg_g1:3]",
		"SetMinSeqs map[si_alice_bob:6]", "SetUserReadSeqs alice map[si_alice_bob:5]"}, h.store.written())
	require.Empty(t, h.world.minSeqs)
	notes := h.notifications(constant.ClearConversationNotification)
	require.Len(t, notes, 2)
	require.Equal(t, "g1", notes[0].RecvID)
	require.Equal(t, int32(constant.ReadGroupChatType), notes[0].SessionType)
	require.Equal(t, []string{mtGroup}, mtTips[sdkws.ClearConversationTips](t, notes[0]).ConversationIDs)
	require.Equal(t, "bob", notes[1].RecvID)
	require.Equal(t, int32(constant.SingleChatType), notes[1].SessionType)
}

func TestUserClearAllMsg(t *testing.T) {
	h := newReadMT(t)
	_, err := h.s.UserClearAllMsg(h.ctx("bob"), &pbmsg.UserClearAllMsgReq{UserID: "bob"})
	require.NoError(t, err)
	require.Equal(t, []string{"SetUserMinSeqs bob map[sg_g1:4 si_alice_bob:6]", "SetUserReadSeqs bob map[sg_g1:3 si_alice_bob:5]"}, h.store.written())
	require.Len(t, h.world.minSeqs, 2)

	_, err = h.s.UserClearAllMsg(h.ctx("carol"), &pbmsg.UserClearAllMsgReq{UserID: "carol"}) // has no conversations
	require.NoError(t, err)
	_, err = h.s.UserClearAllMsg(h.ctx("alice"), &pbmsg.UserClearAllMsgReq{UserID: "bob"})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	for _, op := range []string{"GetMaxSeqs", "GetConversationIDs"} {
		want := h.failWith(op)
		_, err = h.s.UserClearAllMsg(h.ctx("bob"), &pbmsg.UserClearAllMsgReq{UserID: "bob"})
		require.ErrorIs(t, err, want)
	}
}

func TestClearConversationsMsg_Failures(t *testing.T) {
	for _, tt := range []struct {
		op       string
		everyone bool
	}{
		{"GetConversations", false}, {"GetMaxSeqs", false}, {"SetUserMinSeqs", false}, {"SetConversationMinSeq", false},
		{"GetConversations", true}, {"GetMaxSeqs", true}, {"SetMinSeqs", true},
	} {
		t.Run(fmt.Sprint(tt.op, " everyone ", tt.everyone), func(t *testing.T) {
			h := newReadMT(t)
			want := h.failWith(tt.op)
			_, err := h.s.ClearConversationsMsg(h.ctx("bob"), &pbmsg.ClearConversationsMsgReq{UserID: "bob", ConversationIDs: []string{mtSingle},
				DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: tt.everyone, IsSyncSelf: true}})
			require.ErrorIs(t, err, want)
			require.Empty(t, h.notifications(constant.ClearConversationNotification))
			require.Zero(t, h.store.readSeq(mtSingle, "bob"))
		})
	}
	h := newReadMT(t)
	want := h.failWith("SetUserReadSeqs")
	_, err := h.s.ClearConversationsMsg(h.ctx("bob"), &pbmsg.ClearConversationsMsgReq{UserID: "bob", ConversationIDs: []string{mtSingle}})
	require.ErrorIs(t, err, want)
	_, err = h.s.ClearConversationsMsg(h.ctx("alice"), &pbmsg.ClearConversationsMsgReq{UserID: "bob", ConversationIDs: []string{mtSingle}})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
}

func mtDoc(docID string, sendTime int64, seqs ...int64) *model.MsgDocModel {
	doc := &model.MsgDocModel{DocID: docID, Msg: []*model.MsgInfoModel{{}}} // slots without a message are normal
	for _, seq := range seqs {
		doc.Msg = append(doc.Msg, &model.MsgInfoModel{Msg: &model.MsgDataModel{Seq: seq, SendTime: sendTime}})
	}
	return doc
}

func TestDestructMsgs(t *testing.T) {
	h := newMT(t)
	h.store.expired = []*model.MsgDocModel{
		mtDoc("si_alice_bob:0", 100, 2, 100, 99),
		mtDoc("sg_g1:1", 100, 101),        // later messages were already cleared up to 500
		mtDoc("sg_g2:0", 100),             // nothing left in it
		mtDoc("si_alice_bob:1", 999, 101), // too new
	}
	h.store.convMin["sg_g1"] = 500
	resp, err := h.s.DestructMsgs(h.ctx("imAdmin"), &pbmsg.DestructMsgsReq{Timestamp: 100, Limit: 50})
	require.NoError(t, err)
	require.Equal(t, int32(3), resp.Count)
	require.Equal(t, int64(100), h.store.expireBefore)
	require.Equal(t, 50, h.store.expireLimit)
	require.Equal(t, []string{"DeleteDoc si_alice_bob:0", "DropCache si_alice_bob 100", "SetMinSeq si_alice_bob 101",
		"DeleteDoc sg_g1:1", "DropCache sg_g1 100", "DeleteDoc sg_g2:0", "DropCache sg_g2 100"}, h.store.written())
	require.Equal(t, int64(500), h.store.convMin["sg_g1"], "the minimum never goes back")

	resp, err = h.s.DestructMsgs(h.ctx("imAdmin"), &pbmsg.DestructMsgsReq{Timestamp: 100, Limit: 1})
	require.NoError(t, err)
	require.Equal(t, int32(1), resp.Count)
	h.store.expired = h.store.expired[:2]
	resp, err = h.s.DestructMsgs(h.ctx("imAdmin"), &pbmsg.DestructMsgsReq{Timestamp: 99, Limit: 50}) // one too early
	require.NoError(t, err)
	require.Zero(t, resp.Count)
}

func TestDestructMsgs_Failures(t *testing.T) {
	h := newMT(t)
	h.store.expired = []*model.MsgDocModel{mtDoc("si_alice_bob:0", 100, 1)}
	req := &pbmsg.DestructMsgsReq{Timestamp: 100, Limit: 50}
	_, err := h.s.DestructMsgs(h.ctx("alice"), req)
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	for _, op := range []string{"GetRandBeforeMsg", "DeleteDoc"} {
		want := h.failWith(op)
		_, err = h.s.DestructMsgs(h.ctx("imAdmin"), req)
		require.ErrorIs(t, err, want)
		h.store.set(op, nil)
	}
	require.Empty(t, h.store.written())
	want := h.failWith("SetMinSeq")
	_, err = h.s.DestructMsgs(h.ctx("imAdmin"), req)
	require.ErrorIs(t, err, want)
	h.store.expired = []*model.MsgDocModel{mtDoc("no-separator", 100, 1)}
	_, err = h.s.DestructMsgs(h.ctx("imAdmin"), req)
	require.Error(t, err)
}

// KNOWN ISSUE, current behavior. The request means "older than this many seconds". The time is passed on in seconds,
// but messages are stored in milliseconds, so nothing is ever old enough and the request succeeds without deleting.
// conversationIDs is a required field and is not used at all: with the right unit all conversations would be cleaned.
func TestKnownIssue_DeleteMsgPhysicalDeletesNothing(t *testing.T) {
	h := newMT(t)
	const week = 7 * 24 * 3600
	h.store.expired = []*model.MsgDocModel{mtDoc("si_alice_bob:0", time.Now().Add(-30*24*time.Hour).UnixMilli(), 1)}
	_, err := h.s.DeleteMsgPhysical(h.ctx("imAdmin"), &pbmsg.DeleteMsgPhysicalReq{ConversationIDs: []string{mtSingle}, Timestamp: week})
	require.NoError(t, err)
	require.Empty(t, h.store.written())
	require.InDelta(t, time.Now().Unix()-week, h.store.expireBefore, 5, "seconds, but the database compares milliseconds")
}

func TestDeleteMsgPhysical_Refused(t *testing.T) {
	h := newMT(t)
	_, err := h.s.DeleteMsgPhysical(h.ctx("alice"), &pbmsg.DeleteMsgPhysicalReq{Timestamp: 1})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	want := h.failWith("GetRandBeforeMsg")
	_, err = h.s.DeleteMsgPhysical(h.ctx("imAdmin"), &pbmsg.DeleteMsgPhysicalReq{Timestamp: 1})
	require.ErrorIs(t, err, want)
}

func TestGetLastMessageSeqByTime(t *testing.T) {
	h := newReadMT(t) // seq n was sent at mtNow+n
	for sendTime, want := range map[int64]int64{mtNow: 0, mtNow + 1: 1, mtNow + 4: 4, mtNow + 100: 5} {
		resp, err := h.s.GetLastMessageSeqByTime(h.ctx("imAdmin"), &pbmsg.GetLastMessageSeqByTimeReq{ConversationID: mtSingle, Time: sendTime})
		require.NoError(t, err)
		require.Equal(t, want, resp.Seq)
	}
	want := h.failWith("GetLastMessageSeqByTime")
	_, err := h.s.GetLastMessageSeqByTime(h.ctx("imAdmin"), &pbmsg.GetLastMessageSeqByTimeReq{ConversationID: mtSingle})
	require.ErrorIs(t, err, want)
}

func TestConversationAndGetRecvID(t *testing.T) {
	s := newMT(t).s
	for _, tt := range []struct {
		conv *pbconv.Conversation
		user string
		want string
	}{
		{&pbconv.Conversation{ConversationType: constant.SingleChatType, OwnerUserID: "alice", UserID: "bob"}, "alice", "bob"},
		{&pbconv.Conversation{ConversationType: constant.SingleChatType, OwnerUserID: "alice", UserID: "bob"}, "bob", "alice"},
		{&pbconv.Conversation{ConversationType: constant.NotificationChatType, OwnerUserID: "alice", UserID: "system"}, "alice", "system"},
		{&pbconv.Conversation{ConversationType: constant.ReadGroupChatType, OwnerUserID: "alice", GroupID: "g1"}, "alice", "g1"},
		{&pbconv.Conversation{ConversationType: 99, OwnerUserID: "alice", UserID: "bob", GroupID: "g1"}, "alice", ""},
	} {
		require.Equal(t, tt.want, s.conversationAndGetRecvID(tt.conv, tt.user))
	}
}
