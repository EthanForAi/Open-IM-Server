package msg

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/apistruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

const streamContent = `{"type":"markdown","content":"intro"}`

func streamReq(req *pbmsg.SendMsgReq) *pbmsg.SendMsgReq {
	req.MsgData.ContentType = constant.Stream
	req.MsgData.Content = []byte(streamContent)
	return req
}

// newStreamMT has a stream message from alice to bob (or the group) which is sent and stored.
func newStreamMT(t *testing.T, id string) *mtHarness {
	h := newMT(t)
	req, m := streamReq(singleReq("alice", "bob")), mtSingleMsg("alice", "bob", streamContent)
	if id == mtGroup {
		req, m = streamReq(groupReq("alice")), mtGroupMsg("alice", streamContent)
	}
	_, err := h.s.SendMsg(h.ctx("alice"), req)
	require.NoError(t, err)
	m.ContentType = constant.Stream
	h.put(id, m) // client-1
	return h
}

func appendReq(id string, start int64, end bool, packets ...string) *pbmsg.AppendStreamMsgReq {
	return &pbmsg.AppendStreamMsgReq{ConversationID: id, ClientMsgID: "client-1", StartIndex: start, Packets: packets, End: end}
}

func (h *mtHarness) storedStream(id string) apistruct.StreamMsgElem {
	var elem apistruct.StreamMsgElem
	require.NoError(h.t, json.Unmarshal([]byte(h.stored(id, 1).Msg.Content), &elem))
	return elem
}

func TestSendMsg_StreamCreatesRecord(t *testing.T) {
	for id, recvID := range map[string]string{mtSingle: "bob", mtGroup: "g1"} {
		t.Run(id, func(t *testing.T) {
			h := newStreamMT(t, id)
			rec := h.stream.msgs[mtKey(id, "client-1")]
			require.NotNil(t, rec)
			require.Equal(t, "alice", rec.SendUserID)
			require.Equal(t, recvID, rec.RecvID)
			require.Equal(t, "markdown", rec.StreamType)
			require.Equal(t, "intro", rec.StreamContent)
			require.False(t, rec.End)
			require.Len(t, h.store.queuedMsgs(), 1)
		})
	}
}

func TestSendMsg_StreamRefused(t *testing.T) {
	h := newMT(t)
	req := streamReq(singleReq("alice", "bob"))
	req.MsgData.Content = []byte("not json")
	_, err := h.s.SendMsg(h.ctx("alice"), req)
	require.True(t, errs.ErrArgs.Is(err), "%v", err)
	for _, op := range []string{"GetStreamMsg", "CreateStreamMsg"} {
		want := h.failWith(op)
		_, err = h.s.SendMsg(h.ctx("alice"), streamReq(singleReq("alice", "bob")))
		require.ErrorIs(t, err, want)
		h.store.set(op, nil)
	}
	require.Empty(t, h.stream.msgs)
	require.Empty(t, h.store.queuedMsgs())
}

func TestAppendStreamMsg_UntilTheEnd(t *testing.T) {
	for id, recvID := range map[string]string{mtSingle: "bob", mtGroup: "g1"} {
		t.Run(id, func(t *testing.T) {
			h := newStreamMT(t, id)
			for _, req := range []*pbmsg.AppendStreamMsgReq{appendReq(id, 0, false, "a", "b"), appendReq(id, 1, false, "B"), appendReq(id, 2, true, "c")} {
				_, err := h.s.AppendStreamMsg(h.ctx("alice"), req)
				require.NoError(t, err)
				if !req.End {
					require.Equal(t, streamContent, h.stored(id, 1).Msg.Content, "written to the database only once")
				}
			}
			elem := h.storedStream(id)
			require.Equal(t, "markdown", elem.Type)
			require.Equal(t, "intro", elem.Content)
			require.Equal(t, []string{"a", "B", "c"}, elem.Packets)
			require.True(t, elem.End)
			require.InDelta(t, time.Now().UnixMilli(), elem.Deadline, 5000)

			notes := h.notifications(constant.StreamMsgNotification)
			require.Len(t, notes, 3)
			require.Equal(t, []string{"alice", recvID}, []string{notes[2].SendID, notes[2].RecvID})
			tips := mtTips[sdkws.StreamMsgTips](t, notes[2])
			require.Equal(t, id, tips.ConversationID)
			require.Equal(t, "client-1", tips.ClientMsgID)
			require.Equal(t, int64(2), tips.StartIndex)
			require.Equal(t, []string{"c"}, tips.Packets)
			require.True(t, tips.End)
			require.Len(t, h.notifications(constant.ModifyMessageNotification), 1)

			_, err := h.s.AppendStreamMsg(h.ctx("alice"), appendReq(id, 3, false, "d"))
			require.True(t, errs.ErrNoPermission.Is(err), "already ended: %v", err)
			require.Len(t, h.stream.msgs[mtKey(id, "client-1")].Packets, 3)
		})
	}
}

func TestAppendStreamMsg_Failures(t *testing.T) {
	h := newMT(t)
	_, err := h.s.AppendStreamMsg(h.ctx("alice"), appendReq(mtSingle, 0, false, "a"))
	require.ErrorIs(t, err, redis.Nil, "unknown stream")

	h = newStreamMT(t, mtSingle)
	for _, op := range []string{"GetStreamMsgEnd", "AppendStreamMsg"} {
		want := h.failWith(op)
		_, err = h.s.AppendStreamMsg(h.ctx("alice"), appendReq(mtSingle, 0, true, "a"))
		require.ErrorIs(t, err, want)
		h.store.set(op, nil)
	}
	require.Empty(t, h.notifications(constant.StreamMsgNotification))
	require.Equal(t, streamContent, h.stored(mtSingle, 1).Msg.Content)
}

// The stream can end before msgtransfer has given the message a seq.
func TestAppendStreamMsg_FinalContentIsRetried(t *testing.T) {
	h := newStreamMT(t, mtSingle)
	h.lock.failOnce = errors500("Lock") // the attempt inside the request
	_, err := h.s.AppendStreamMsg(h.ctx("alice"), appendReq(mtSingle, 0, true, "a"))
	require.NoError(t, err, "the sender does not have to wait")
	require.Eventually(t, func() bool { return h.stored(mtSingle, 1).Msg.Content != streamContent }, 5*time.Second, 2*time.Millisecond)
	require.Equal(t, []string{"a"}, h.storedStream(mtSingle).Packets)
}

// KNOWN ISSUE, current behavior. The caller is not compared with the sender of the stream. Any user who knows the two
// IDs can write into it, and readers see the text as written by the sender. Only the sender should be able to append.
func TestKnownIssue_AnybodyCanAppendToAStream(t *testing.T) {
	h := newStreamMT(t, mtSingle)
	_, err := h.s.AppendStreamMsg(h.ctx("carol"), appendReq(mtSingle, 0, false, "forged"))
	require.NoError(t, err)
	resp, err := h.s.GetStreamMsg(h.ctx("bob"), &pbmsg.GetStreamMsgReq{ConversationID: mtSingle, ClientMsgID: "client-1"})
	require.NoError(t, err)
	require.Equal(t, "alice", resp.UserID)
	require.Equal(t, []string{"forged"}, resp.Packets)
}

// The peer must not become the owner of a stream by sending one with the same client ID.
func TestSendMsg_StreamOfSomebodyElseIsNotTakenOver(t *testing.T) {
	for id, req := range map[string]*pbmsg.SendMsgReq{mtSingle: singleReq("bob", "alice"), mtGroup: groupReq("bob")} {
		t.Run(id, func(t *testing.T) {
			h := newStreamMT(t, id)
			_, err := h.s.SendMsg(h.ctx("bob"), streamReq(req))
			require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
			require.Equal(t, "alice", h.stream.msgs[mtKey(id, "client-1")].SendUserID)
			require.Len(t, h.store.queuedMsgs(), 1, "only the message of alice")
		})
	}
}

// The sender may retry a message whose response got lost, but a finished stream stays finished.
func TestSendMsg_StreamRetryBySender(t *testing.T) {
	h := newStreamMT(t, mtSingle)
	_, err := h.s.AppendStreamMsg(h.ctx("alice"), appendReq(mtSingle, 0, false, "a"))
	require.NoError(t, err)
	_, err = h.s.SendMsg(h.ctx("alice"), streamReq(singleReq("alice", "bob")))
	require.NoError(t, err)
	require.Equal(t, map[int64]string{0: "a"}, h.stream.msgs[mtKey(mtSingle, "client-1")].Packets)

	_, err = h.s.AppendStreamMsg(h.ctx("alice"), appendReq(mtSingle, 1, true, "b"))
	require.NoError(t, err)
	_, err = h.s.SendMsg(h.ctx("alice"), streamReq(singleReq("alice", "bob")))
	require.True(t, errs.ErrNoPermission.Is(err), "%v", err)
	require.True(t, h.stream.msgs[mtKey(mtSingle, "client-1")].End)
}

func TestSendMsg_RefusedStreamLeavesNoRecord(t *testing.T) {
	h := newMT(t)
	h.world.blacks["bob"] = "alice"
	_, err := h.s.SendMsg(h.ctx("alice"), streamReq(singleReq("alice", "bob")))
	require.True(t, servererrs.ErrBlockedByPeer.Is(err), "%v", err)
	_, err = h.s.SendMsg(h.ctx("carol"), streamReq(groupReq("carol")))
	require.True(t, servererrs.ErrNotInGroupYet.Is(err) || errs.ErrNoPermission.Is(err), "%v", err)
	require.Empty(t, h.store.queuedMsgs())
	require.Empty(t, h.stream.msgs)
}

func TestGetStreamMsg_FromCache(t *testing.T) {
	now := time.Now().UnixMilli()
	packets := map[int64]string{0: "a", 1: "b", 3: "after a gap"}
	for _, tt := range []struct {
		name         string
		end, wantEnd bool
		updated      int64
	}{
		{"running", false, false, now},
		{"just before the timeout", false, false, now - StreamTimeoutEndMillisecond + 5000},
		{"sender disappeared", false, true, now - StreamTimeoutEndMillisecond},
		{"ended", true, true, now - 2*StreamTimeoutEndMillisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			h.stream.msgs[mtKey(mtSingle, "c1")] = &cache.StreamMsg{SendUserID: "alice", Packets: packets, End: tt.end, UpdateTime: tt.updated}
			resp, err := h.s.GetStreamMsg(h.ctx("bob"), &pbmsg.GetStreamMsgReq{ConversationID: mtSingle, ClientMsgID: "c1"})
			require.NoError(t, err)
			require.Equal(t, "alice", resp.UserID)
			require.Equal(t, []string{"a", "b"}, resp.Packets)
			require.Equal(t, tt.wantEnd, resp.End)
			if tt.end {
				require.Equal(t, tt.updated, resp.DeadlineTime)
			}
		})
	}
}

// When the record has expired the message itself is used.
func TestGetStreamMsg_FromDatabase(t *testing.T) {
	const timedOut = mtNow + 1 + StreamTimeoutEndMillisecond
	for _, tt := range []struct {
		name, content string
		contentType   int32
		clientMsgID   string
		seq           int64
		want          errs.CodeError
		packets       []string
		deadline      int64
	}{
		{name: "ended", content: `{"packets":["a","b"],"end":true,"deadline":77}`, seq: 1, packets: []string{"a", "b"}, deadline: 77},
		{name: "never ended", content: `{"packets":null}`, seq: 1, deadline: timedOut},
		{name: "broken content", content: `oops`, seq: 1, deadline: timedOut},
		{name: "empty content", content: ``, seq: 1, deadline: timedOut},
		{name: "no seq given", content: `{}`, seq: 0, want: errs.ErrRecordNotFound},
		{name: "unknown seq", content: `{}`, seq: 5, want: errs.ErrRecordNotFound},
		{name: "other message at this seq", content: `{}`, seq: 1, clientMsgID: "other", want: errs.ErrRecordNotFound},
		{name: "not a stream", content: `{}`, contentType: constant.Text, seq: 1, want: errs.ErrNoPermission},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			m := mtSingleMsg("alice", "bob", tt.content)
			m.ContentType = constant.Stream
			if tt.contentType != 0 {
				m.ContentType = tt.contentType
			}
			m.ClientMsgID = tt.clientMsgID
			h.put(mtSingle, m)
			resp, err := h.s.GetStreamMsg(h.ctx("bob"), &pbmsg.GetStreamMsgReq{ConversationID: mtSingle, ClientMsgID: "client-1", Seq: tt.seq})
			if tt.want != nil {
				require.True(t, tt.want.Is(err), "%v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "alice", resp.UserID)
			require.Equal(t, tt.packets, resp.Packets)
			require.True(t, resp.End)
			require.Equal(t, tt.deadline, resp.DeadlineTime)
		})
	}
}

func TestGetStreamMsg_Failures(t *testing.T) {
	h := newMT(t)
	h.store.docs[mtSingle] = map[int64]*model.MsgInfoModel{}
	for _, op := range []string{"GetMessageBySeqs", "GetStreamMsg"} {
		want := h.failWith(op)
		_, err := h.s.GetStreamMsg(h.ctx("bob"), &pbmsg.GetStreamMsgReq{ConversationID: mtSingle, ClientMsgID: "c1", Seq: 1})
		require.ErrorIs(t, err, want)
	}
}
