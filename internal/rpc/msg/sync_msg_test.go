package msg

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

func pullReq(userID string, order sdkws.PullOrder, ranges ...*sdkws.SeqRange) *sdkws.PullMessageBySeqsReq {
	return &sdkws.PullMessageBySeqsReq{UserID: userID, Order: order, SeqRanges: ranges}
}

func mtSeqs(msgs []*sdkws.MsgData) []int64 {
	var res []int64
	for _, m := range msgs {
		res = append(res, m.Seq)
	}
	return res
}

func TestPullMessageBySeqs_Ranges(t *testing.T) {
	const asc, desc = sdkws.PullOrder_PullOrderAsc, sdkws.PullOrder_PullOrderDesc
	for _, tt := range []struct {
		name             string
		begin, end, num  int64
		userMin, userMax int64
		order            sdkws.PullOrder
		want             []int64 // nil: the conversation is missing in the response
		isEnd            bool
	}{
		{"newer messages left", 1, 4, 10, 0, 0, asc, []int64{1, 2, 3, 4}, false},
		{"up to the newest", 2, 5, 10, 0, 0, asc, []int64{2, 3, 4, 5}, true},
		{"beyond the newest", 4, 100, 10, 0, 0, asc, []int64{4, 5}, true},
		{"older messages left", 2, 5, 10, 1, 0, desc, []int64{2, 3, 4, 5}, false},
		{"down to the oldest", 1, 5, 10, 1, 0, desc, []int64{1, 2, 3, 4, 5}, true},
		{"num keeps the newest of the range", 1, 5, 2, 0, 0, asc, []int64{4, 5}, true},
		{"num equals the range", 1, 5, 5, 0, 0, asc, []int64{1, 2, 3, 4, 5}, true},
		{"after the user cleared his history", 1, 5, 10, 4, 0, desc, []int64{4, 5}, true},
		{"everything was cleared", 1, 5, 10, 6, 0, desc, nil, false},
		{"after the user was removed", 1, 5, 10, 0, 3, asc, []int64{1, 2, 3}, true},
		{"only messages after the user was removed", 4, 5, 10, 0, 3, asc, nil, false},
		{"end before begin", 4, 2, 10, 0, 0, asc, nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newReadMT(t)
			h.store.userMin[mtKey(mtSingle, "bob")] = tt.userMin
			h.world.convs["bob"][mtSingle].MaxSeq = tt.userMax
			resp, err := h.s.PullMessageBySeqs(h.ctx("bob"), pullReq("bob", tt.order, &sdkws.SeqRange{ConversationID: mtSingle, Begin: tt.begin, End: tt.end, Num: tt.num}))
			require.NoError(t, err)
			require.Empty(t, resp.NotificationMsgs)
			if tt.want == nil {
				require.NotContains(t, resp.Msgs, mtSingle)
				return
			}
			require.Equal(t, tt.want, mtSeqs(resp.Msgs[mtSingle].Msgs))
			require.Equal(t, tt.isEnd, resp.Msgs[mtSingle].IsEnd)
		})
	}
}

func TestPullMessageBySeqs_Notifications(t *testing.T) {
	const asc, desc = sdkws.PullOrder_PullOrderAsc, sdkws.PullOrder_PullOrderDesc
	for _, tt := range []struct {
		name             string
		begin, end       int64
		userMin, userMax int64
		order            sdkws.PullOrder
		want             []int64
		isEnd            bool
	}{
		{"part", 1, 2, 1, 0, asc, []int64{1, 2}, false},
		{"up to the newest", 2, 9, 1, 0, asc, []int64{2, 3}, true},
		{"older ones left", 2, 3, 1, 0, desc, []int64{2, 3}, false},
		{"down to the oldest", 1, 3, 1, 0, desc, []int64{1, 2, 3}, true},
		{"limits of the user", 1, 3, 2, 2, asc, []int64{2}, true},
		{"outside the limits", 1, 1, 2, 2, asc, nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const id = "n_alice_bob"
			h := newMT(t)
			for i := 0; i < 3; i++ {
				h.put(id, mtSingleMsg("alice", "bob", "note"))
			}
			h.store.userMin[mtKey(id, "bob")], h.store.userMax[mtKey(id, "bob")] = tt.userMin, tt.userMax
			resp, err := h.s.PullMessageBySeqs(h.ctx("bob"), pullReq("bob", tt.order, &sdkws.SeqRange{ConversationID: id, Begin: tt.begin, End: tt.end}))
			require.NoError(t, err)
			require.Empty(t, resp.Msgs)
			if tt.want == nil {
				require.Empty(t, resp.NotificationMsgs)
				return
			}
			require.Equal(t, tt.want, mtSeqs(resp.NotificationMsgs[id].Msgs))
			require.Equal(t, tt.isEnd, resp.NotificationMsgs[id].IsEnd)
		})
	}
}

func TestPullMessageBySeqs_OneBadRangeDoesNotStopTheOthers(t *testing.T) {
	h := newReadMT(t)
	h.put("n_g1", mtGroupMsg("olga", "note"))
	resp, err := h.s.PullMessageBySeqs(h.ctx("bob"), pullReq("bob", sdkws.PullOrder_PullOrderAsc,
		&sdkws.SeqRange{ConversationID: "si_bob_carol", Begin: 1, End: 1, Num: 1}, // no such conversation
		&sdkws.SeqRange{ConversationID: mtSingle, Begin: 9, End: 1, Num: 1},       // invalid
		&sdkws.SeqRange{ConversationID: "n_g1", Begin: 1, End: 1, Num: 1},
		&sdkws.SeqRange{ConversationID: mtGroup, Begin: 1, End: 1, Num: 1}))
	require.NoError(t, err)
	require.Len(t, resp.Msgs, 1)
	require.Equal(t, []int64{1}, mtSeqs(resp.Msgs[mtGroup].Msgs))
	require.Equal(t, []int64{1}, mtSeqs(resp.NotificationMsgs["n_g1"].Msgs))

	resp, err = h.s.PullMessageBySeqs(h.ctx("bob"), pullReq("bob", sdkws.PullOrder_PullOrderAsc))
	require.NoError(t, err)
	require.Empty(t, resp.Msgs)

	_, err = h.s.PullMessageBySeqs(h.ctx("alice"), pullReq("bob", sdkws.PullOrder_PullOrderAsc))
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
}

// One conversation that can not be read does not fail the request. The client sees that it is missing and asks again.
func TestPullMessageBySeqs_DatabaseFailure(t *testing.T) {
	h := newReadMT(t)
	h.put("n_g1", mtGroupMsg("olga", "note"))
	h.failWith("GetMessageBySeqs")
	resp, err := h.s.PullMessageBySeqs(h.ctx("bob"), pullReq("bob", sdkws.PullOrder_PullOrderAsc,
		&sdkws.SeqRange{ConversationID: "n_g1", Begin: 1, End: 1, Num: 1}, &sdkws.SeqRange{ConversationID: mtGroup, Begin: 1, End: 1, Num: 1}))
	require.NoError(t, err)
	require.Empty(t, resp.Msgs)
	require.Empty(t, resp.NotificationMsgs)
}

func TestPullMessageBySeqs_MissingMessagesAreMarkedDeleted(t *testing.T) {
	h := newReadMT(t)
	delete(h.store.docs[mtSingle], 2)
	resp, err := h.s.PullMessageBySeqs(h.ctx("bob"), pullReq("bob", sdkws.PullOrder_PullOrderAsc, &sdkws.SeqRange{ConversationID: mtSingle, Begin: 1, End: 3, Num: 3}))
	require.NoError(t, err)
	msgs := resp.Msgs[mtSingle].Msgs
	require.Equal(t, []int64{1, 2, 3}, mtSeqs(msgs), "clients need every seq to see that nothing is missing")
	require.Equal(t, int32(constant.MsgStatusHasDeleted), msgs[1].Status)
	require.Empty(t, msgs[1].Content)
}

type mtSeqCounter struct {
	controller.CommonMsgDatabase
	asked int
}

func (c *mtSeqCounter) GetMsgBySeqs(ctx context.Context, userID, id string, seqs []int64) (int64, int64, []*sdkws.MsgData, error) {
	c.asked = len(seqs)
	return c.CommonMsgDatabase.GetMsgBySeqs(ctx, userID, id, seqs)
}

// KNOWN ISSUE, current behavior. For notifications num is ignored and a list with every number of the range is built
// before the range is compared with the existing seqs. One request with a huge range can use up the memory of the
// service. The range should be limited to the maximum seq first, as it is for chat messages.
func TestKnownIssue_NotificationRangeIsNotLimited(t *testing.T) {
	h := newMT(t)
	h.put("n_alice_bob", mtSingleMsg("alice", "bob", "note"))
	counter := &mtSeqCounter{CommonMsgDatabase: h.s.MsgDatabase}
	h.s.MsgDatabase = counter
	resp, err := h.s.PullMessageBySeqs(h.ctx("bob"), pullReq("bob", sdkws.PullOrder_PullOrderAsc, &sdkws.SeqRange{ConversationID: "n_alice_bob", Begin: 1, End: 100000, Num: 1}))
	require.NoError(t, err)
	require.Len(t, resp.NotificationMsgs["n_alice_bob"].Msgs, 1)
	require.Equal(t, 100000, counter.asked)
}

func TestGetSeqMessage(t *testing.T) {
	h := newReadMT(t)
	h.put("n_g1", mtGroupMsg("olga", "note"))
	h.store.userMin[mtKey(mtSingle, "bob")] = 2
	h.store.userMax[mtKey(mtSingle, "bob")] = 4
	get := func(order sdkws.PullOrder, convs ...*pbmsg.ConversationSeqs) *pbmsg.GetSeqMessageResp {
		resp, err := h.s.GetSeqMessage(h.ctx("bob"), &pbmsg.GetSeqMessageReq{UserID: "bob", Conversations: convs, Order: order})
		require.NoError(t, err)
		return resp
	}

	resp := get(sdkws.PullOrder_PullOrderAsc, &pbmsg.ConversationSeqs{ConversationID: mtSingle, Seqs: []int64{0, -1, 1, 2, 4, 5}},
		&pbmsg.ConversationSeqs{ConversationID: "n_g1", Seqs: []int64{1}})
	require.Equal(t, []int64{2, 4}, mtSeqs(resp.Msgs[mtSingle].Msgs))
	require.True(t, resp.Msgs[mtSingle].IsEnd)
	require.Equal(t, int64(4), resp.Msgs[mtSingle].EndSeq)
	require.Equal(t, []int64{1}, mtSeqs(resp.NotificationMsgs["n_g1"].Msgs))
	require.NotContains(t, resp.Msgs, "n_g1")

	resp = get(sdkws.PullOrder_PullOrderDesc, &pbmsg.ConversationSeqs{ConversationID: mtSingle, Seqs: []int64{1, 2}})
	require.True(t, resp.Msgs[mtSingle].IsEnd)
	require.Equal(t, int64(2), resp.Msgs[mtSingle].EndSeq)

	// The same conversation twice, and only seqs the user may not see.
	resp = get(sdkws.PullOrder_PullOrderAsc, &pbmsg.ConversationSeqs{ConversationID: mtSingle, Seqs: []int64{2}}, &pbmsg.ConversationSeqs{ConversationID: mtSingle, Seqs: []int64{3}})
	require.Equal(t, []int64{2, 3}, mtSeqs(resp.Msgs[mtSingle].Msgs))
	resp = get(sdkws.PullOrder_PullOrderAsc, &pbmsg.ConversationSeqs{ConversationID: mtSingle, Seqs: []int64{5}})
	require.Empty(t, resp.Msgs[mtSingle].Msgs)
	require.True(t, resp.Msgs[mtSingle].IsEnd)

	want := h.failWith("GetMessageBySeqs")
	_, err := h.s.GetSeqMessage(h.ctx("bob"), &pbmsg.GetSeqMessageReq{UserID: "bob", Conversations: []*pbmsg.ConversationSeqs{{ConversationID: mtSingle, Seqs: []int64{2}}}})
	require.ErrorIs(t, err, want)
}

func TestGetMaxSeq(t *testing.T) {
	h := newReadMT(t)
	h.put("n_alice_bob", mtSingleMsg("alice", "bob", "note"))
	h.put("n_g1", mtGroupMsg("olga", "note"), mtGroupMsg("olga", "note"))
	h.put("n_bob_bob", mtSingleMsg("bob", "bob", "note"))
	h.put("n_alice_alice", mtSingleMsg("alice", "alice", "note"))
	resp, err := h.s.GetMaxSeq(h.ctx("bob"), &sdkws.GetMaxSeqReq{UserID: "bob"})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{mtSingle: 5, mtGroup: 3, "n_alice_bob": 1, "n_g1": 2, "n_bob_bob": 1}, resp.MaxSeqs)

	resp, err = h.s.GetMaxSeq(h.ctx("carol"), &sdkws.GetMaxSeqReq{UserID: "carol"})
	require.NoError(t, err)
	require.Empty(t, resp.MaxSeqs)

	_, err = h.s.GetMaxSeq(h.ctx("alice"), &sdkws.GetMaxSeqReq{UserID: "bob"})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	for _, op := range []string{"GetMaxSeqs", "GetConversationIDs"} {
		want := h.failWith(op)
		_, err = h.s.GetMaxSeq(h.ctx("bob"), &sdkws.GetMaxSeqReq{UserID: "bob"})
		require.ErrorIs(t, err, want)
	}
}

func TestGetLastMessage(t *testing.T) {
	h := newReadMT(t)
	last := func(ids ...string) map[string]*sdkws.MsgData {
		resp, err := h.s.GetLastMessage(h.ctx("bob"), &pbmsg.GetLastMessageReq{UserID: "bob", ConversationIDs: ids})
		require.NoError(t, err)
		return resp.Msgs
	}
	msgs := last(mtSingle, mtSingle, mtGroup, "si_bob_carol") // the last one has no messages
	require.Len(t, msgs, 2)
	require.Equal(t, int64(5), msgs[mtSingle].Seq)
	require.Equal(t, int64(3), msgs[mtGroup].Seq)

	h.store.docs[mtSingle][5].Revoke = &model.RevokeModel{UserID: "alice"}
	require.Equal(t, int32(constant.MsgRevokeNotification), last(mtSingle)[mtSingle].ContentType)
	require.Empty(t, last())

	want := h.failWith("GetLastMessage")
	_, err := h.s.GetLastMessage(h.ctx("bob"), &pbmsg.GetLastMessageReq{UserID: "bob", ConversationIDs: []string{mtGroup}})
	require.ErrorIs(t, err, want)
}

func TestGetServerTime(t *testing.T) {
	resp, err := newMT(t).s.GetServerTime(context.Background(), &pbmsg.GetServerTimeReq{})
	require.NoError(t, err)
	require.InDelta(t, time.Now().UnixMilli(), resp.ServerTime, 5000)
}

func TestSearchMessage(t *testing.T) {
	h := newMT(t)
	named := mtSingleMsg("alice", "bob", "hello")
	named.SenderNickname, named.SenderFaceURL, named.CreateTime, named.SendTime, named.Seq = "Old name", "old.png", mtNow, mtNow+1, 7
	h.store.search = []*model.MsgInfoModel{
		{Msg: named},
		{Msg: mtSingleMsg("alice", "bob", "revoked"), Revoke: &model.RevokeModel{UserID: "alice"}},
		{Msg: mtSingleMsg("deleted-user", "bob", "x")},
		{Msg: mtGroupMsg("olga", "group")},
		{Msg: &model.MsgDataModel{SendID: "imAdmin", RecvID: "carol", SessionType: constant.NotificationChatType}},
	}
	resp, err := h.s.SearchMessage(h.ctx("imAdmin"), &pbmsg.SearchMessageReq{})
	require.NoError(t, err)
	require.Equal(t, int32(len(h.store.search)+10), resp.ChatLogsNum, "the total, not the size of the page")
	require.Len(t, resp.ChatLogs, 5)

	got := resp.ChatLogs[0].ChatLog
	require.Equal(t, "Old name", got.SenderNickname, "the name at the time of sending")
	require.Equal(t, "Nick bob", got.RecvNickname)
	require.Equal(t, "old.png", got.SenderFaceURL)
	require.Equal(t, "hello", got.Content)
	require.Equal(t, []int64{mtNow, mtNow + 1, 7}, []int64{got.CreateTime, got.SendTime, got.Seq})
	require.False(t, resp.ChatLogs[0].IsRevoked)
	require.True(t, resp.ChatLogs[1].IsRevoked)
	require.Equal(t, "Nick alice", resp.ChatLogs[1].ChatLog.SenderNickname)
	require.Empty(t, resp.ChatLogs[2].ChatLog.SenderNickname)

	got = resp.ChatLogs[3].ChatLog
	require.Equal(t, h.world.groups["g1"].GroupName, got.GroupName)
	require.Equal(t, uint32(5), got.GroupMemberCount)
	require.Equal(t, "g1", got.RecvID)
	require.Equal(t, int32(constant.WorkingGroup), got.GroupType)
	require.Equal(t, "Nick carol", resp.ChatLogs[4].ChatLog.RecvNickname)
}

func TestSearchMessage_EmptyAndRefused(t *testing.T) {
	h := newMT(t)
	resp, err := h.s.SearchMessage(h.ctx("imAdmin"), &pbmsg.SearchMessageReq{})
	require.NoError(t, err)
	require.Empty(t, resp.ChatLogs)
	_, err = h.s.SearchMessage(h.ctx("alice"), &pbmsg.SearchMessageReq{})
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)

	h.store.search = []*model.MsgInfoModel{{Msg: mtSingleMsg("alice", "bob", "x")}, {Msg: mtGroupMsg("olga", "x")}}
	for _, op := range []string{"GetGroupInfoCache", "GetDesignateUsers", "SearchMessage"} {
		want := h.failWith(op)
		_, err = h.s.SearchMessage(h.ctx("imAdmin"), &pbmsg.SearchMessageReq{})
		require.ErrorIs(t, err, want)
	}
}

// KNOWN ISSUE, current behavior. A message of a group which no longer exists makes the whole search fail with a nil
// dereference. The group fields should stay empty, like the name of a deleted user does.
func TestKnownIssue_SearchPanicsWhenGroupIsMissing(t *testing.T) {
	h := newMT(t)
	h.store.search = []*model.MsgInfoModel{{Msg: mtGroupMsg("olga", "x")}}
	delete(h.world.groups, "g1")
	require.Panics(t, func() { _, _ = h.s.SearchMessage(h.ctx("imAdmin"), &pbmsg.SearchMessageReq{}) })
}

// KNOWN ISSUE, current behavior. The avatar of the group is written over the avatar of the sender, and the field made
// for it, groupFaceURL, stays empty.
func TestKnownIssue_SearchReplacesSenderAvatarWithGroupAvatar(t *testing.T) {
	h := newMT(t)
	h.world.groups["g1"].FaceURL = "g1.png"
	m := mtGroupMsg("olga", "x")
	m.SenderFaceURL = "olga.png"
	h.store.search = []*model.MsgInfoModel{{Msg: m}}
	resp, err := h.s.SearchMessage(h.ctx("imAdmin"), &pbmsg.SearchMessageReq{})
	require.NoError(t, err)
	require.Equal(t, "g1.png", resp.ChatLogs[0].ChatLog.SenderFaceURL)
	require.Empty(t, resp.ChatLogs[0].ChatLog.GroupFaceURL)
}

// KNOWN ISSUE, current behavior. The group is read from the cache for messages, which has no owner, so groupOwner of a
// search result is always empty.
func TestKnownIssue_SearchNeverReturnsGroupOwner(t *testing.T) {
	h := newMT(t)
	h.store.search = []*model.MsgInfoModel{{Msg: mtGroupMsg("bob", "x")}}
	resp, err := h.s.SearchMessage(h.ctx("imAdmin"), &pbmsg.SearchMessageReq{})
	require.NoError(t, err)
	require.Equal(t, "olga", h.world.groups["g1"].OwnerUserID)
	require.Empty(t, resp.ChatLogs[0].ChatLog.GroupOwner)
}
