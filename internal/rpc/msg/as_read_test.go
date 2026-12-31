package msg

import (
	"testing"

	"github.com/stretchr/testify/require"

	cbapi "github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/msgprocessor"
	"github.com/openimsdk/protocol/constant"
	pbconv "github.com/openimsdk/protocol/conversation"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/utils/datautil"
	"github.com/redis/go-redis/v9"
)

// newReadMT has five messages in the single chat (1, 3, 5 from alice) and three in the group.
func newReadMT(t *testing.T) *mtHarness {
	h := newMT(t)
	for i := 0; i < 5; i++ {
		if i%2 == 0 {
			h.put(mtSingle, mtSingleMsg("alice", "bob", "m"))
		} else {
			h.put(mtSingle, mtSingleMsg("bob", "alice", "m"))
		}
	}
	h.put(mtGroup, mtGroupMsg("alice", "a"), mtGroupMsg("bob", "b"), mtGroupMsg("olga", "c"))
	h.store.convTime[mtSingle], h.store.convTime[mtGroup] = mtNow, mtNow+1
	return h
}

func TestGetConversationsHasReadAndMaxSeq(t *testing.T) {
	h := newReadMT(t)
	h.store.userRead[mtKey(mtSingle, "bob")] = 3
	h.world.convs["bob"][mtGroup].MaxSeq = 2 // bob was removed from the group after seq 2
	h.world.pinned["bob"] = []string{mtGroup}

	resp, err := h.s.GetConversationsHasReadAndMaxSeq(h.ctx("bob"), &pbmsg.GetConversationsHasReadAndMaxSeqReq{UserID: "bob"})
	require.NoError(t, err)
	require.Len(t, resp.Seqs, 2)
	single, group := resp.Seqs[mtSingle], resp.Seqs[mtGroup]
	require.Equal(t, []int64{3, 5, mtNow}, []int64{single.HasReadSeq, single.MaxSeq, single.MaxSeqTime})
	require.Equal(t, []int64{0, 2, mtNow + 1}, []int64{group.HasReadSeq, group.MaxSeq, group.MaxSeqTime})
	require.Empty(t, resp.PinnedConversationIDs)

	resp, err = h.s.GetConversationsHasReadAndMaxSeq(h.ctx("bob"), &pbmsg.GetConversationsHasReadAndMaxSeqReq{
		UserID: "bob", ConversationIDs: []string{mtSingle}, ReturnPinned: true})
	require.NoError(t, err)
	require.Len(t, resp.Seqs, 1)
	require.Contains(t, resp.Seqs, mtSingle)
	require.Equal(t, []string{mtGroup}, resp.PinnedConversationIDs)

	resp, err = h.s.GetConversationsHasReadAndMaxSeq(h.ctx("carol"), &pbmsg.GetConversationsHasReadAndMaxSeqReq{UserID: "carol"})
	require.NoError(t, err)
	require.Empty(t, resp.Seqs)

	_, err = h.s.GetConversationsHasReadAndMaxSeq(h.ctx("alice"), &pbmsg.GetConversationsHasReadAndMaxSeqReq{UserID: "bob"})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	_, err = h.s.GetConversationsHasReadAndMaxSeq(h.ctx("imAdmin"), &pbmsg.GetConversationsHasReadAndMaxSeqReq{UserID: "bob"})
	require.NoError(t, err)
}

func TestGetConversationsHasReadAndMaxSeq_Failures(t *testing.T) {
	for _, op := range []string{"GetConversationIDs", "GetUserReadSeqs", "GetConversation", "GetMaxSeqsWithTime", "GetPinnedConversationIDs"} {
		t.Run(op, func(t *testing.T) {
			h := newReadMT(t)
			want := h.failWith(op)
			_, err := h.s.GetConversationsHasReadAndMaxSeq(h.ctx("bob"), &pbmsg.GetConversationsHasReadAndMaxSeqReq{UserID: "bob", ReturnPinned: true})
			require.ErrorIs(t, err, want)
		})
	}
}

// The max seq tells how many messages others exchanged, so their conversations are left out.
func TestGetConversationsHasReadAndMaxSeq_ConversationsOfOthersAreLeftOut(t *testing.T) {
	h := newReadMT(t)
	h.world.addConv("carol", &pbconv.Conversation{ConversationID: "si_carol_olga", ConversationType: constant.SingleChatType, UserID: "olga"})
	get := func(user string, ids ...string) []string {
		resp, err := h.s.GetConversationsHasReadAndMaxSeq(h.ctx(user), &pbmsg.GetConversationsHasReadAndMaxSeqReq{UserID: "carol", ConversationIDs: ids})
		require.NoError(t, err)
		return datautil.Keys(resp.Seqs)
	}
	others := []string{mtSingle, mtGroup, "n_alice_bob", "n_g1", "n_alice_alice"}
	own := []string{"si_carol_olga", "n_carol_olga", "n_carol_carol"}
	require.Empty(t, get("carol", others...))
	require.ElementsMatch(t, own, get("carol", append(own, others...)...))
	require.ElementsMatch(t, append(own, others...), get("imAdmin", append(own, others...)...))
}

func TestSetConversationHasReadSeq(t *testing.T) {
	h := newReadMT(t)
	_, err := h.s.SetConversationHasReadSeq(h.ctx("bob"), &pbmsg.SetConversationHasReadSeqReq{UserID: "bob", ConversationID: mtSingle, HasReadSeq: 5})
	require.NoError(t, err)
	require.Equal(t, int64(5), h.store.readSeq(mtSingle, "bob"))

	// Only the other devices of bob are told, and the notification is not stored.
	notes := h.notifications(constant.HasReadReceipt)
	require.Len(t, notes, 1)
	require.Equal(t, "bob", notes[0].SendID)
	require.Equal(t, "bob", notes[0].RecvID)
	require.False(t, msgprocessor.Options(notes[0].Options).IsHistory())
	tips := mtTips[sdkws.MarkAsReadTips](t, notes[0])
	require.Equal(t, "bob", tips.MarkAsReadUserID)
	require.Equal(t, mtSingle, tips.ConversationID)
	require.Equal(t, int64(5), tips.HasReadSeq)
	require.Empty(t, tips.Seqs)
}

func TestSetConversationHasReadSeq_Refused(t *testing.T) {
	h := newReadMT(t)
	_, err := h.s.SetConversationHasReadSeq(h.ctx("bob"), &pbmsg.SetConversationHasReadSeqReq{UserID: "bob", ConversationID: mtSingle, HasReadSeq: 6})
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	_, err = h.s.SetConversationHasReadSeq(h.ctx("alice"), &pbmsg.SetConversationHasReadSeqReq{UserID: "bob", ConversationID: mtSingle, HasReadSeq: 1})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	for _, op := range []string{"GetMaxSeq", "SetUserReadSeq"} {
		want := h.failWith(op)
		_, err = h.s.SetConversationHasReadSeq(h.ctx("bob"), &pbmsg.SetConversationHasReadSeqReq{UserID: "bob", ConversationID: mtSingle, HasReadSeq: 1})
		require.ErrorIs(t, err, want)
		h.store.set(op, nil)
	}
	require.Empty(t, h.store.written())
	require.Empty(t, h.notifications(constant.HasReadReceipt))
}

func TestMarkMsgsAsRead(t *testing.T) {
	h := newReadMT(t)
	hook := h.startHook(nil)
	h.s.config.WebhooksConfig.AfterSingleMsgRead = config.AfterConfig{Enable: true, Timeout: 5}
	_, err := h.s.MarkMsgsAsRead(h.ctx("bob"), &pbmsg.MarkMsgsAsReadReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{1, 2, 3}})
	require.NoError(t, err)

	require.True(t, h.stored(mtSingle, 1).IsRead)
	require.False(t, h.stored(mtSingle, 2).IsRead, "bob can not read his own message for alice")
	require.True(t, h.stored(mtSingle, 3).IsRead)
	require.False(t, h.stored(mtSingle, 5).IsRead)
	require.Contains(t, h.store.written(), "DropCache si_alice_bob 3")
	require.Equal(t, int64(3), h.store.readSeq(mtSingle, "bob"))

	notes := h.notifications(constant.HasReadReceipt)
	require.Len(t, notes, 1)
	require.Equal(t, "bob", notes[0].SendID)
	require.Equal(t, "alice", notes[0].RecvID)
	require.Equal(t, int32(constant.SingleChatType), notes[0].SessionType)
	require.True(t, msgprocessor.Options(notes[0].Options).IsHistory(), "alice gets the receipt even if she is offline now")
	tips := mtTips[sdkws.MarkAsReadTips](t, notes[0])
	require.Equal(t, []int64{1, 2, 3}, tips.Seqs)
	require.Equal(t, int64(3), tips.HasReadSeq)

	calls := h.called(hook, cbapi.CallbackAfterSingleMsgReadCommand)
	require.Len(t, calls, 1)
	require.Equal(t, "bob", calls[0].body["userID"])
	require.Equal(t, mtSingle, calls[0].body["conversationID"])
	require.Equal(t, []any{1.0, 2.0, 3.0}, calls[0].body["Seqs"])
}

func TestMarkMsgsAsRead_ReadPositionNeverGoesBack(t *testing.T) {
	h := newReadMT(t)
	h.store.userRead[mtKey(mtSingle, "bob")] = 5
	_, err := h.s.MarkMsgsAsRead(h.ctx("bob"), &pbmsg.MarkMsgsAsReadReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{1}})
	require.NoError(t, err)
	require.True(t, h.stored(mtSingle, 1).IsRead)
	require.Equal(t, int64(5), h.store.readSeq(mtSingle, "bob"))
	require.NotContains(t, h.store.written(), "SetUserReadSeq si_alice_bob bob 1")
}

func TestMarkMsgsAsRead_Refused(t *testing.T) {
	h := newReadMT(t)
	req := func(seqs ...int64) *pbmsg.MarkMsgsAsReadReq {
		return &pbmsg.MarkMsgsAsReadReq{UserID: "bob", ConversationID: mtSingle, Seqs: seqs}
	}
	_, err := h.s.MarkMsgsAsRead(h.ctx("bob"), req(6))
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	_, err = h.s.MarkMsgsAsRead(h.ctx("alice"), req(1))
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	r := req(1)
	r.UserID = "carol"
	_, err = h.s.MarkMsgsAsRead(h.ctx("carol"), r)
	require.True(t, errs.ErrRecordNotFound.Is(err), "carol has no such conversation: %v", err)
	for _, op := range []string{"GetMaxSeq", "GetConversation", "MarkRead"} {
		want := h.failWith(op)
		_, err = h.s.MarkMsgsAsRead(h.ctx("bob"), req(1))
		require.ErrorIs(t, err, want)
		h.store.set(op, nil)
	}
	require.Empty(t, h.store.written())
	for _, op := range []string{"GetUserReadSeq", "SetUserReadSeq"} {
		want := h.failWith(op)
		_, err = h.s.MarkMsgsAsRead(h.ctx("bob"), req(1))
		require.ErrorIs(t, err, want)
		h.store.set(op, nil)
	}
	require.Empty(t, h.notifications(constant.HasReadReceipt))

	h.store.set("GetUserReadSeq", redis.Nil) // nothing read so far
	h.store.set("SetUserReadSeq", nil)
	_, err = h.s.MarkMsgsAsRead(h.ctx("bob"), req(1))
	require.NoError(t, err)
}

func TestMarkMsgsAsRead_SeqsInAnyOrder(t *testing.T) {
	h := newReadMT(t)
	_, err := h.s.MarkMsgsAsRead(h.ctx("bob"), &pbmsg.MarkMsgsAsReadReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{99, 1}})
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	require.Empty(t, h.store.written())
	_, err = h.s.MarkMsgsAsRead(h.ctx("bob"), &pbmsg.MarkMsgsAsReadReq{UserID: "bob", ConversationID: mtSingle, Seqs: []int64{5, 1}})
	require.NoError(t, err)
	require.Equal(t, int64(5), h.store.readSeq(mtSingle, "bob"))
	notes := h.notifications(constant.HasReadReceipt)
	require.Len(t, notes, 1)
	require.Equal(t, int64(5), mtTips[sdkws.MarkAsReadTips](t, notes[0]).HasReadSeq)
}

func TestMarkConversationAsRead_Single(t *testing.T) {
	for _, tt := range []struct {
		name           string
		current, upTo  int64
		seqs, wantSeqs []int64
		wantRead       int64
	}{
		{"from the beginning", 0, 3, nil, []int64{1, 2, 3}, 3},
		{"only what is new", 2, 5, nil, []int64{3, 4, 5}, 5},
		{"with seqs which were missed before", 4, 5, []int64{1, 5}, []int64{5, 1}, 5},
		{"position is older, seqs are still marked", 5, 3, []int64{2, 3}, []int64{2, 3}, 5},
		{"nothing new", 5, 5, nil, nil, 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newReadMT(t)
			hook := h.startHook(nil)
			h.s.config.WebhooksConfig.AfterSingleMsgRead = config.AfterConfig{Enable: true, Timeout: 5}
			h.s.config.WebhooksConfig.AfterGroupMsgRead = config.AfterConfig{Enable: true, Timeout: 5}
			h.store.userRead[mtKey(mtSingle, "bob")] = tt.current
			_, err := h.s.MarkConversationAsRead(h.ctx("bob"), &pbmsg.MarkConversationAsReadReq{UserID: "bob", ConversationID: mtSingle, HasReadSeq: tt.upTo, Seqs: tt.seqs})
			require.NoError(t, err)
			require.Equal(t, tt.wantRead, h.store.readSeq(mtSingle, "bob"))
			for _, seq := range tt.wantSeqs {
				require.Equal(t, seq%2 == 1, h.stored(mtSingle, seq).IsRead, "only messages of alice")
			}
			if len(tt.wantSeqs) == 0 {
				require.Empty(t, h.store.written())
			}
			notes := h.notifications(constant.HasReadReceipt)
			require.Len(t, notes, 1)
			require.Equal(t, "alice", notes[0].RecvID)
			tips := mtTips[sdkws.MarkAsReadTips](t, notes[0])
			require.Equal(t, tt.wantSeqs, tips.Seqs)
			require.Equal(t, tt.wantRead, tips.HasReadSeq)
			require.Len(t, h.called(hook, cbapi.CallbackAfterSingleMsgReadCommand), 1)
			require.Empty(t, h.called(hook, cbapi.CallbackAfterGroupMsgReadCommand))
		})
	}
}

func TestMarkConversationAsRead_GroupAndNotificationAccount(t *testing.T) {
	for _, tt := range []struct {
		name, id string
		groupCBs int
	}{{"group", mtGroup, 1}, {"notification account", "sn_bob_system", 0}} {
		t.Run(tt.name, func(t *testing.T) {
			h := newReadMT(t)
			hook := h.startHook(nil)
			h.s.config.WebhooksConfig.AfterSingleMsgRead = config.AfterConfig{Enable: true, Timeout: 5}
			h.s.config.WebhooksConfig.AfterGroupMsgRead = config.AfterConfig{Enable: true, Timeout: 5}
			h.world.addConv("bob", &pbconv.Conversation{ConversationID: "sn_bob_system", ConversationType: constant.NotificationChatType, UserID: "system"})
			h.store.userRead[mtKey(tt.id, "bob")] = 1
			for _, upTo := range []int64{3, 2} { // the second request is late
				_, err := h.s.MarkConversationAsRead(h.ctx("bob"), &pbmsg.MarkConversationAsReadReq{UserID: "bob", ConversationID: tt.id, HasReadSeq: upTo})
				require.NoError(t, err)
			}
			require.Equal(t, []string{"SetUserReadSeq " + tt.id + " bob 3"}, h.store.written(), "messages of others are not marked")
			notes := h.notifications(constant.HasReadReceipt)
			require.Len(t, notes, 2)
			for _, n := range notes { // other members do not learn who has read
				require.Equal(t, "bob", n.SendID)
				require.Equal(t, "bob", n.RecvID)
				require.Equal(t, int32(constant.SingleChatType), n.SessionType)
				require.Equal(t, int64(3), mtTips[sdkws.MarkAsReadTips](t, n).HasReadSeq)
			}
			calls := h.called(hook, cbapi.CallbackAfterGroupMsgReadCommand)
			require.Len(t, calls, 2*tt.groupCBs)
			if tt.groupCBs > 0 {
				require.Equal(t, "bob", calls[0].body["receiveID"])
				require.Equal(t, 3.0, calls[0].body["unreadMsgNum"])
			}
			require.Empty(t, h.called(hook, cbapi.CallbackAfterSingleMsgReadCommand))
		})
	}
}

func TestMarkConversationAsRead_Refused(t *testing.T) {
	for _, id := range []string{mtSingle, mtGroup} {
		h := newReadMT(t)
		req := &pbmsg.MarkConversationAsReadReq{UserID: "bob", ConversationID: id, HasReadSeq: 1}
		_, err := h.s.MarkConversationAsRead(h.ctx("alice"), req)
		require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
		_, err = h.s.MarkConversationAsRead(h.ctx("carol"), &pbmsg.MarkConversationAsReadReq{UserID: "carol", ConversationID: id, HasReadSeq: 1})
		require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)
		ops := []string{"GetConversation", "GetUserReadSeq", "SetUserReadSeq"}
		if id == mtSingle {
			ops = append(ops, "MarkRead")
		}
		for _, op := range ops {
			want := h.failWith(op)
			_, err = h.s.MarkConversationAsRead(h.ctx("bob"), req)
			require.ErrorIs(t, err, want, op)
			h.store.set(op, nil)
		}
		require.Empty(t, h.notifications(constant.HasReadReceipt))
	}
}

// KNOWN ISSUE, current behavior. Unlike the two other requests this one does not compare the position with the maximum
// seq. The position ends up in the future, so new messages never count as unread. In a single chat the server also
// builds a list with every number in between, so one request with a huge number can use up the memory of the service.
func TestKnownIssue_MarkConversationAsReadAcceptsSeqAboveMax(t *testing.T) {
	h := newReadMT(t)
	_, err := h.s.MarkConversationAsRead(h.ctx("bob"), &pbmsg.MarkConversationAsReadReq{UserID: "bob", ConversationID: mtSingle, HasReadSeq: 5000})
	require.NoError(t, err)
	require.Equal(t, int64(5000), h.store.readSeq(mtSingle, "bob"))
	require.Contains(t, h.store.written(), "DropCache si_alice_bob 5000")
	notes := h.notifications(constant.HasReadReceipt)
	require.Len(t, notes, 1)
	require.Len(t, mtTips[sdkws.MarkAsReadTips](t, notes[0]).Seqs, 5000)
}

func TestMsgNotificationSender(t *testing.T) {
	h := newMT(t)
	ctx := h.ctx("bob")
	h.s.msgNotificationSender.UserDeleteMsgsNotification(ctx, "bob", mtGroup, []int64{1, 2})
	h.s.msgNotificationSender.MarkAsReadNotification(ctx, mtSingle, constant.SingleChatType, "bob", "alice", []int64{3}, 3)

	notes := h.notifications(constant.DeleteMsgsNotification)
	require.Len(t, notes, 1)
	require.Equal(t, []string{"bob", "bob"}, []string{notes[0].SendID, notes[0].RecvID})
	require.Equal(t, int32(constant.SingleChatType), notes[0].SessionType)
	tips := mtTips[sdkws.DeleteMsgsTips](t, notes[0])
	require.Equal(t, "bob", tips.UserID)
	require.Equal(t, mtGroup, tips.ConversationID)
	require.Equal(t, []int64{1, 2}, tips.Seqs)

	notes = h.notifications(constant.HasReadReceipt)
	require.Len(t, notes, 1)
	require.Equal(t, []string{"bob", "alice"}, []string{notes[0].SendID, notes[0].RecvID})
	require.Equal(t, []int64{3}, mtTips[sdkws.MarkAsReadTips](t, notes[0]).Seqs)
}
