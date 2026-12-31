package msg

import (
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/checker"
	"github.com/openimsdk/tools/errs"
)

func TestSeqQueries(t *testing.T) {
	h := newReadMT(t)
	h.store.userRead[mtKey(mtSingle, "bob")] = 3
	ctx := h.ctx("imAdmin")

	max, err := h.s.GetConversationMaxSeq(ctx, &pbmsg.GetConversationMaxSeqReq{ConversationID: mtSingle})
	require.NoError(t, err)
	require.Equal(t, int64(5), max.MaxSeq)
	infos, err := h.s.GetMaxSeqs(ctx, &pbmsg.GetMaxSeqsReq{ConversationIDs: []string{mtSingle, mtGroup}})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{mtSingle: 5, mtGroup: 3}, infos.MaxSeqs)
	infos, err = h.s.GetHasReadSeqs(ctx, &pbmsg.GetHasReadSeqsReq{UserID: "bob", ConversationIDs: []string{mtSingle, mtGroup}})
	require.NoError(t, err)
	require.Equal(t, int64(3), infos.MaxSeqs[mtSingle])
	require.Zero(t, infos.MaxSeqs[mtGroup])

	h.store.set("GetMaxSeq", redis.Nil) // a conversation without messages is not an error
	max, err = h.s.GetConversationMaxSeq(ctx, &pbmsg.GetConversationMaxSeqReq{ConversationID: "si_new"})
	require.NoError(t, err)
	require.Zero(t, max.MaxSeq)

	want := h.failWith("GetMaxSeq")
	_, err = h.s.GetConversationMaxSeq(ctx, &pbmsg.GetConversationMaxSeqReq{ConversationID: mtSingle})
	require.ErrorIs(t, err, want)
	want = h.failWith("GetMaxSeqs")
	_, err = h.s.GetMaxSeqs(ctx, &pbmsg.GetMaxSeqsReq{ConversationIDs: []string{mtSingle}})
	require.ErrorIs(t, err, want)
	want = h.failWith("GetUserReadSeqs")
	_, err = h.s.GetHasReadSeqs(ctx, &pbmsg.GetHasReadSeqsReq{UserID: "bob"})
	require.ErrorIs(t, err, want)
}

func TestGetMsgByConversationIDs(t *testing.T) {
	h := newReadMT(t)
	resp, err := h.s.GetMsgByConversationIDs(h.ctx("imAdmin"), &pbmsg.GetMsgByConversationIDsReq{
		ConversationIDs: []string{mtSingle, mtGroup}, MaxSeqs: map[string]int64{mtSingle: 4, mtGroup: 3}})
	require.NoError(t, err)
	require.Len(t, resp.MsgDatas, 2)
	require.Equal(t, int64(4), resp.MsgDatas[mtSingle].Seq)
	require.Equal(t, "bob", resp.MsgDatas[mtSingle].SendID)
	require.Equal(t, int64(3), resp.MsgDatas[mtGroup].Seq)

	resp, err = h.s.GetMsgByConversationIDs(h.ctx("imAdmin"), &pbmsg.GetMsgByConversationIDsReq{
		ConversationIDs: []string{"si_no_messages", mtSingle, mtGroup}, MaxSeqs: map[string]int64{"si_no_messages": 1, mtSingle: 1}})
	require.NoError(t, err)
	require.Len(t, resp.MsgDatas, 1, "without messages or without a seq the conversation is left out")
	require.Equal(t, int64(1), resp.MsgDatas[mtSingle].Seq)
}

func TestSetUserSeqs(t *testing.T) {
	for name, call := range map[string]func(h *mtHarness, users ...string) error{
		"conversations min seq": func(h *mtHarness, users ...string) error {
			_, err := h.s.SetUserConversationsMinSeq(h.ctx("imAdmin"), &pbmsg.SetUserConversationsMinSeqReq{UserIDs: users, ConversationID: mtGroup, Seq: 7})
			return err
		},
		"min seq": func(h *mtHarness, users ...string) error {
			_, err := h.s.SetUserConversationMinSeq(h.ctx("imAdmin"), &pbmsg.SetUserConversationMinSeqReq{OwnerUserID: users, ConversationID: mtGroup, MinSeq: 7})
			return err
		},
		"max seq": func(h *mtHarness, users ...string) error {
			_, err := h.s.SetUserConversationMaxSeq(h.ctx("imAdmin"), &pbmsg.SetUserConversationMaxSeqReq{OwnerUserID: users, ConversationID: mtGroup, MaxSeq: 7})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newMT(t)
			require.NoError(t, call(h))
			require.Empty(t, h.store.written())
			require.NoError(t, call(h, "alice", "bob"))
			seqs, other, op := h.store.userMin, h.store.userMax, "SetUserMinSeq"
			switch name {
			case "max seq":
				seqs, other, op = other, seqs, "SetUserMaxSeq"
			case "conversations min seq":
				op = "SetUserMinSeqs"
			}
			require.Equal(t, map[string]int64{mtKey(mtGroup, "alice"): 7, mtKey(mtGroup, "bob"): 7}, seqs)
			require.Empty(t, other)
			want := h.failWith(op)
			require.ErrorIs(t, call(h, "alice"), want)
		})
	}
}

func TestGetActiveConversation(t *testing.T) {
	h := newMT(t)
	h.store.convTime = map[string]int64{"old": 1, "new": 3, "middle": 2}
	h.store.convMax["new"], h.store.convMax["old"], h.store.convMax["middle"] = 9, 1, 1
	ids := []string{"old", "new", "middle", "not cached"}
	for limit, want := range map[int64][]string{1: {"new"}, 2: {"new", "middle"}, 3: {"new", "middle", "old"}, 10: {"new", "middle", "old"}} {
		resp, err := h.s.GetActiveConversation(h.ctx("imAdmin"), &pbmsg.GetActiveConversationReq{ConversationIDs: ids, Limit: limit})
		require.NoError(t, err)
		var got []string
		for _, c := range resp.Conversations {
			got = append(got, c.ConversationID)
		}
		require.Equal(t, want, got, "limit %d", limit)
		require.Equal(t, int64(9), resp.Conversations[0].MaxSeq)
		require.Equal(t, int64(3), resp.Conversations[0].LastTime)
	}
	resp, err := h.s.GetActiveConversation(h.ctx("imAdmin"), &pbmsg.GetActiveConversationReq{ConversationIDs: ids})
	require.NoError(t, err)
	require.Len(t, resp.Conversations, 3, "all of them, in no particular order")

	want := h.failWith("GetCacheMaxSeqWithTime")
	_, err = h.s.GetActiveConversation(h.ctx("imAdmin"), &pbmsg.GetActiveConversationReq{ConversationIDs: ids})
	require.ErrorIs(t, err, want)
}

func TestSendMsgStatus(t *testing.T) {
	h := newMT(t)
	resp, err := h.s.GetSendMsgStatus(h.ctx("imAdmin"), &pbmsg.GetSendMsgStatusReq{})
	require.NoError(t, err)
	require.Equal(t, int32(constant.MsgStatusNotExist), resp.Status)

	_, err = h.s.SetSendMsgStatus(h.ctx("imAdmin"), &pbmsg.SetSendMsgStatusReq{Status: constant.MsgSendSuccessed})
	require.NoError(t, err)
	require.Equal(t, map[string]int32{"op-1": constant.MsgSendSuccessed}, h.store.status, "saved under the operation ID")
	resp, err = h.s.GetSendMsgStatus(h.ctx("imAdmin"), &pbmsg.GetSendMsgStatusReq{})
	require.NoError(t, err)
	require.Equal(t, int32(constant.MsgSendSuccessed), resp.Status)

	want := h.failWith("GetSendMsgStatus")
	_, err = h.s.GetSendMsgStatus(h.ctx("imAdmin"), &pbmsg.GetSendMsgStatusReq{})
	require.ErrorIs(t, err, want)
	want = h.failWith("SetSendMsgStatus")
	_, err = h.s.SetSendMsgStatus(h.ctx("imAdmin"), &pbmsg.SetSendMsgStatusReq{Status: 1})
	require.ErrorIs(t, err, want)
}

func TestIsNotFound(t *testing.T) {
	for _, err := range []error{redis.Nil, mongo.ErrNoDocuments, errs.Wrap(redis.Nil), errs.WrapMsg(mongo.ErrNoDocuments, "x")} {
		require.True(t, IsNotFound(err), "%v", err)
	}
	for _, err := range []error{nil, errors.New("x"), errs.ErrInternalServer.Wrap()} {
		require.False(t, IsNotFound(err), "%v", err)
	}
}

func TestGetActiveUser(t *testing.T) {
	h := newMT(t)
	h.store.userCounts = []*model.UserCount{{UserID: "bob", Count: 20}, {UserID: "deleted-user", Count: 10}}
	req := &pbmsg.GetActiveUserReq{Start: mtNow, End: mtNow + 5, Group: true, Ase: true, Pagination: &sdkws.RequestPagination{PageNumber: 2, ShowNumber: 10}}
	resp, err := h.s.GetActiveUser(h.ctx("imAdmin"), req)
	require.NoError(t, err)
	require.Equal(t, []int64{30, 3}, []int64{resp.MsgCount, resp.UserCount})
	require.Equal(t, map[string]int64{"2026-01-01": 30}, resp.DateCount)
	require.Len(t, resp.Users, 2)
	require.Equal(t, "Nick bob", resp.Users[0].User.Nickname)
	require.Equal(t, int64(20), resp.Users[0].Count)
	require.Equal(t, "deleted-user", resp.Users[1].User.Nickname, "the ID stands in for the name")
	require.Equal(t, []int64{mtNow, mtNow + 5}, []int64{h.store.rangeStart.UnixMilli(), h.store.rangeEnd.UnixMilli()})
	require.Equal(t, []any{true, true, int32(2), int32(10)}, h.store.rangeArgs)

	want := h.failWith("GetDesignateUsers")
	_, err = h.s.GetActiveUser(h.ctx("imAdmin"), req)
	require.ErrorIs(t, err, want)
	h.store.userCounts = nil
	resp, err = h.s.GetActiveUser(h.ctx("imAdmin"), req)
	require.NoError(t, err)
	require.Empty(t, resp.Users)
	want = h.failWith("RangeUserSendCount")
	_, err = h.s.GetActiveUser(h.ctx("imAdmin"), req)
	require.ErrorIs(t, err, want)
	_, err = h.s.GetActiveUser(h.ctx("alice"), req)
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
}

func TestGetActiveGroup(t *testing.T) {
	h := newMT(t)
	h.world.groups["g2"] = &sdkws.GroupInfo{GroupID: "g2", GroupName: "Group Two"}
	h.store.groupCounts = []*model.GroupCount{{GroupID: "g2", Count: 25}, {GroupID: "g1", Count: 15}}
	req := &pbmsg.GetActiveGroupReq{Start: mtNow, End: mtNow + 5, Ase: true, Pagination: &sdkws.RequestPagination{PageNumber: 2, ShowNumber: 10}}
	resp, err := h.s.GetActiveGroup(h.ctx("imAdmin"), req)
	require.NoError(t, err)
	require.Equal(t, []int64{40, 4}, []int64{resp.MsgCount, resp.GroupCount})
	require.Equal(t, map[string]int64{"2026-01-01": 40}, resp.DateCount)
	require.Len(t, resp.Groups, 2)
	require.Equal(t, "Group Two", resp.Groups[0].Group.GroupName)
	require.Equal(t, int64(25), resp.Groups[0].Count)
	require.Equal(t, "g1", resp.Groups[1].Group.GroupID)
	require.Equal(t, int64(15), resp.Groups[1].Count)
	require.Equal(t, []any{true, int32(2), int32(10)}, h.store.rangeArgs)

	want := h.failWith("GetGroupInfoCache")
	_, err = h.s.GetActiveGroup(h.ctx("imAdmin"), req)
	require.ErrorIs(t, err, want)
	h.store.groupCounts = nil
	resp, err = h.s.GetActiveGroup(h.ctx("imAdmin"), req)
	require.NoError(t, err)
	require.Empty(t, resp.Groups)
	want = h.failWith("RangeGroupSendCount")
	_, err = h.s.GetActiveGroup(h.ctx("imAdmin"), req)
	require.ErrorIs(t, err, want)
	_, err = h.s.GetActiveGroup(h.ctx("alice"), req)
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
}

// KNOWN ISSUE, current behavior. Groups which no longer exist are missing in the list of group infos, but the code
// reads both lists by the same index. It panics. The fallback to the group ID a few lines below was meant for this.
func TestKnownIssue_ActiveGroupsPanicWhenGroupIsMissing(t *testing.T) {
	h := newMT(t)
	h.store.groupCounts = []*model.GroupCount{{GroupID: "gone", Count: 25}, {GroupID: "g1", Count: 15}}
	req := &pbmsg.GetActiveGroupReq{Pagination: &sdkws.RequestPagination{PageNumber: 1, ShowNumber: 10}}
	require.Panics(t, func() { _, _ = h.s.GetActiveGroup(h.ctx("imAdmin"), req) })
}

// KNOWN ISSUE, current behavior. These requests have no check for a missing pagination, so the handler dereferences nil
// and the caller gets "internal error" instead of "invalid arguments".
func TestKnownIssue_StatisticsPanicWithoutPagination(t *testing.T) {
	h := newMT(t)
	require.NoError(t, checker.Validate(&pbmsg.GetActiveUserReq{}))
	require.NoError(t, checker.Validate(&pbmsg.GetActiveGroupReq{}))
	require.Panics(t, func() { _, _ = h.s.GetActiveUser(h.ctx("imAdmin"), &pbmsg.GetActiveUserReq{}) })
	require.Panics(t, func() { _, _ = h.s.GetActiveGroup(h.ctx("imAdmin"), &pbmsg.GetActiveGroupReq{}) })
}

// The RPC interceptor runs these checks before the handler. Handlers rely on them, for example MarkMsgsAsRead reads
// the last seq without looking at the length.
func TestRequestChecks(t *testing.T) {
	data := func(change func(m *sdkws.MsgData)) *pbmsg.SendMsgReq {
		req := singleReq("alice", "bob")
		change(req.MsgData)
		return req
	}
	for name, req := range map[string]any{
		"send without data":              &pbmsg.SendMsgReq{},
		"send without sender":            data(func(m *sdkws.MsgData) { m.SendID = "" }),
		"send without content":           data(func(m *sdkws.MsgData) { m.Content = nil }),
		"notification session with text": data(func(m *sdkws.MsgData) { m.SessionType = constant.NotificationChatType }),
		"revoke without user":            revokeReq("", "c", 1),
		"revoke without conversation":    revokeReq("u", "", 1),
		"revoke seq 0":                   revokeReq("u", "c", 0),
		"mark messages without seqs":     &pbmsg.MarkMsgsAsReadReq{UserID: "u", ConversationID: "c"},
		"mark messages with seq 0":       &pbmsg.MarkMsgsAsReadReq{UserID: "u", ConversationID: "c", Seqs: []int64{1, 0}},
		"mark messages without user":     &pbmsg.MarkMsgsAsReadReq{ConversationID: "c", Seqs: []int64{1}},
		"mark conversation up to 0":      &pbmsg.MarkConversationAsReadReq{UserID: "u", ConversationID: "c"},
		"mark conversation with seq 0":   &pbmsg.MarkConversationAsReadReq{UserID: "u", ConversationID: "c", HasReadSeq: 1, Seqs: []int64{0}},
		"mark conversation without ID":   &pbmsg.MarkConversationAsReadReq{UserID: "u", HasReadSeq: 1},
		"set read seq 0":                 &pbmsg.SetConversationHasReadSeqReq{UserID: "u", ConversationID: "c"},
		"set negative read seq":          &pbmsg.SetConversationHasReadSeqReq{UserID: "u", ConversationID: "c", HasReadSeq: -1},
		"clear without conversations":    &pbmsg.ClearConversationsMsgReq{UserID: "u"},
		"clear without user":             &pbmsg.ClearConversationsMsgReq{ConversationIDs: []string{"c"}},
		"clear all without user":         &pbmsg.UserClearAllMsgReq{},
		"delete without conversation":    &pbmsg.DeleteMsgsReq{UserID: "u", Seqs: []int64{1}},
		"delete without user":            &pbmsg.DeleteMsgsReq{ConversationID: "c", Seqs: []int64{1}},
		"delete without seqs":            &pbmsg.DeleteMsgsReq{UserID: "u", ConversationID: "c"},
		"delete physically without IDs":  &pbmsg.DeleteMsgPhysicalReq{Timestamp: 1},
		"destruct in the future":         &pbmsg.DestructMsgsReq{Timestamp: 1 << 50, Limit: 1},
		"destruct without limit":         &pbmsg.DestructMsgsReq{Timestamp: 1},
		"append without conversation":    &pbmsg.AppendStreamMsgReq{ClientMsgID: "m", Packets: []string{"a"}},
		"append without message":         &pbmsg.AppendStreamMsgReq{ConversationID: "c", Packets: []string{"a"}},
		"append nothing":                 &pbmsg.AppendStreamMsgReq{ConversationID: "c", ClientMsgID: "m"},
		"append an empty packet":         &pbmsg.AppendStreamMsgReq{ConversationID: "c", ClientMsgID: "m", Packets: []string{"a", ""}},
		"append at a negative index":     &pbmsg.AppendStreamMsgReq{ConversationID: "c", ClientMsgID: "m", Packets: []string{"a"}, StartIndex: -1},
		"get stream without message":     &pbmsg.GetStreamMsgReq{ConversationID: "c"},
		"modify without content":         &pbmsg.ModifyMessageReq{ConversationID: "c", Seq: 1},
		"modify with plain text":         &pbmsg.ModifyMessageReq{ConversationID: "c", Seq: 1, NewContent: "x"},
		"modify seq 0":                   &pbmsg.ModifyMessageReq{ConversationID: "c", NewContent: "{}"},
		"send status out of range":       &pbmsg.SetSendMsgStatusReq{Status: 4},
		"read and max seq without user":  &pbmsg.GetConversationsHasReadAndMaxSeqReq{},
		"max seq without conversation":   &pbmsg.GetConversationMaxSeqReq{},
	} {
		t.Run(name, func(t *testing.T) {
			err := checker.Validate(req)
			require.True(t, errs.ErrArgs.Is(err), "%v", err)
		})
	}
	for name, req := range map[string]any{
		"text": singleReq("alice", "bob"),
		"notification account": data(func(m *sdkws.MsgData) {
			m.SessionType, m.ContentType = constant.NotificationChatType, constant.OANotification
		}),
		"end without packets":    &pbmsg.AppendStreamMsgReq{ConversationID: "c", ClientMsgID: "m", End: true},
		"smallest revoke seq":    revokeReq("u", "c", 1),
		"smallest destruct":      &pbmsg.DestructMsgsReq{Timestamp: 1, Limit: 1},
		"biggest send status":    &pbmsg.SetSendMsgStatusReq{Status: 3},
		"modify with JSON":       &pbmsg.ModifyMessageReq{ConversationID: "c", Seq: 1, NewContent: "{}"},
		"mark conversation to 1": &pbmsg.MarkConversationAsReadReq{UserID: "u", ConversationID: "c", HasReadSeq: 1},
	} {
		t.Run("valid "+name, func(t *testing.T) { require.NoError(t, checker.Validate(req)) })
	}
}
