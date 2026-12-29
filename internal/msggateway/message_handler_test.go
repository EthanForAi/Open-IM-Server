package msggateway

import (
	"context"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/push"
	"github.com/openimsdk/protocol/sdkws"
)

func newGwGrpcHandler() (*GrpcHandler, *gwMsgRPC, *gwPushRPC) {
	m, p := &gwMsgRPC{}, &gwPushRPC{}
	return NewGrpcHandler(validator.New(), &rpcli.MsgClient{MsgClient: m}, &rpcli.PushMsgServiceClient{PushMsgServiceClient: p}), m, p
}

func TestGrpcHandler_ForwardsRequestAndAnswer(t *testing.T) {
	h, rpc, _ := newGwGrpcHandler()
	msgData := &sdkws.MsgData{SendID: "alice", RecvID: "bob", Content: []byte("hi")}
	for _, tc := range []struct {
		rpc           string
		call          func(context.Context, *Req) ([]byte, error)
		in, forwarded proto.Message
		out, want     proto.Message
	}{
		{"GetMaxSeq", h.GetSeq, &sdkws.GetMaxSeqReq{UserID: "alice"}, nil,
			&sdkws.GetMaxSeqResp{}, &sdkws.GetMaxSeqResp{MaxSeqs: map[string]int64{"si_a_b": 7}}},
		{"SendMsg", h.SendMessage, msgData, &msg.SendMsgReq{MsgData: msgData},
			&msg.SendMsgResp{}, &msg.SendMsgResp{ServerMsgID: "s1", ClientMsgID: "c1", SendTime: 9}},
		{"PullMessageBySeqs", h.PullMessageBySeqList, &sdkws.PullMessageBySeqsReq{UserID: "alice", Order: 1}, nil,
			&sdkws.PullMessageBySeqsResp{}, &sdkws.PullMessageBySeqsResp{Msgs: map[string]*sdkws.PullMsgs{"si_a_b": {IsEnd: true}}}},
		{"GetConversationsHasReadAndMaxSeq", h.GetConversationsHasReadAndMaxSeq, &msg.GetConversationsHasReadAndMaxSeqReq{UserID: "alice"}, nil,
			&msg.GetConversationsHasReadAndMaxSeqResp{}, &msg.GetConversationsHasReadAndMaxSeqResp{Seqs: map[string]*msg.Seqs{"si_a_b": {MaxSeq: 5, HasReadSeq: 3}}}},
		{"GetSeqMessage", h.GetSeqMessage, &msg.GetSeqMessageReq{UserID: "alice"}, nil,
			&msg.GetSeqMessageResp{}, &msg.GetSeqMessageResp{Msgs: map[string]*sdkws.PullMsgs{"si_a_b": {IsEnd: true}}}},
		{"GetLastMessage", h.GetLastMessage, &msg.GetLastMessageReq{UserID: "alice"}, nil,
			&msg.GetLastMessageResp{}, &msg.GetLastMessageResp{Msgs: map[string]*sdkws.MsgData{"si_a_b": {ServerMsgID: "last"}}}},
	} {
		t.Run(tc.rpc, func(t *testing.T) {
			rpc.err, rpc.method = nil, ""
			req := gwReq(1)
			req.Data = mustGwMarshal(t, tc.in)
			b, err := tc.call(context.Background(), &req)
			require.NoError(t, err)
			assert.Equal(t, tc.rpc, rpc.method)
			if tc.forwarded == nil {
				tc.forwarded = tc.in
			}
			assert.True(t, proto.Equal(tc.forwarded, rpc.req), "forwarded %v", rpc.req)
			require.NoError(t, proto.Unmarshal(b, tc.out))
			assert.True(t, proto.Equal(tc.want, tc.out), "answered %v", tc.out)

			rpc.err = errGwDownstream
			b, err = tc.call(context.Background(), &req)
			assert.ErrorIs(t, err, errGwDownstream)
			assert.Nil(t, b)

			rpc.method = ""
			req.Data = []byte{0xff}
			_, err = tc.call(context.Background(), &req)
			assert.Error(t, err, "malformed payload")
			assert.Empty(t, rpc.method, "a malformed payload must not reach the service")
		})
	}
}

func TestGrpcHandler_PullRequestsNeedACompleteEnvelope(t *testing.T) {
	h, rpc, _ := newGwGrpcHandler()
	for name, call := range map[string]func(context.Context, *Req) ([]byte, error){
		"seqs": h.PullMessageBySeqList, "read": h.GetConversationsHasReadAndMaxSeq, "message": h.GetSeqMessage,
	} {
		_, err := call(context.Background(), &Req{ReqIdentifier: 1, SendID: "alice"})
		assert.Error(t, err, name)
	}
	_, _, err := h.SetUserDeviceBackground(context.Background(), &Req{})
	assert.Error(t, err)
	assert.Empty(t, rpc.method)
}

func TestGrpcHandler_LogoutDeletesThePushToken(t *testing.T) {
	h, _, rpc := newGwGrpcHandler()
	in := &push.DelUserPushTokenReq{UserID: "alice", PlatformID: 1}
	_, err := h.UserLogout(context.Background(), &Req{Data: mustGwMarshal(t, in)})
	require.NoError(t, err)
	assert.True(t, proto.Equal(in, rpc.req))

	rpc.err, rpc.req = errGwDownstream, nil
	_, err = h.UserLogout(context.Background(), &Req{Data: mustGwMarshal(t, in)})
	assert.ErrorIs(t, err, errGwDownstream)
	rpc.req = nil
	_, err = h.UserLogout(context.Background(), &Req{Data: []byte{0xff}})
	assert.Error(t, err)
	assert.Nil(t, rpc.req)
}

func TestGrpcHandler_BackgroundStatus(t *testing.T) {
	h, _, _ := newGwGrpcHandler()
	for _, want := range []bool{true, false} {
		req := gwReq(WsSetBackgroundStatus)
		req.Data = mustGwMarshal(t, &sdkws.SetAppBackgroundStatusReq{UserID: "alice", IsBackground: want})
		_, got, err := h.SetUserDeviceBackground(context.Background(), &req)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	req := gwReq(WsSetBackgroundStatus)
	req.Data = []byte{0xff}
	_, _, err := h.SetUserDeviceBackground(context.Background(), &req)
	assert.Error(t, err)
}

// KNOWN ISSUE, current behavior. A signaling request (1004) is forwarded without its content: the message
// service receives nil and answers "msgData is nil", so signaling can never work through this identifier.
// It should forward the payload, or be rejected as unsupported.
func TestKnownIssue_SignalMessageDropsItsPayload(t *testing.T) {
	h, rpc, _ := newGwGrpcHandler()
	req := gwReq(WSSendSignalMsg)
	req.Data = mustGwMarshal(t, &sdkws.MsgData{SendID: "alice"})
	_, err := h.SendSignalMessage(context.Background(), &req)
	require.NoError(t, err)
	assert.Equal(t, "SendMsg", rpc.method)
	assert.Nil(t, rpc.req.(*msg.SendMsgReq))

	rpc.err = errGwDownstream
	_, err = h.SendSignalMessage(context.Background(), &req)
	assert.ErrorIs(t, err, errGwDownstream)
}
