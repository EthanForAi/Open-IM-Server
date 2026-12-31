package msggateway

import (
	"context"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

type fakeMsgRPC struct {
	msg.MsgClient
	sent []*sdkws.MsgData
}

func (f *fakeMsgRPC) SendMsg(_ context.Context, in *msg.SendMsgReq, _ ...grpc.CallOption) (*msg.SendMsgResp, error) {
	f.sent = append(f.sent, in.MsgData)
	return &msg.SendMsgResp{ServerMsgID: "s1"}, nil
}

// Only the server creates notifications. A client which could send them would be able to fake system events, and
// notifications skip the group membership and blacklist checks.
func TestSendMessage_ClientsCannotSendNotifications(t *testing.T) {
	for _, tt := range []struct {
		name                     string
		sessionType, contentType int32
		allowed                  bool
	}{
		{"text", constant.SingleChatType, constant.Text, true},
		{"group text", constant.ReadGroupChatType, constant.Text, true},
		{"typing", constant.SingleChatType, constant.Typing, true},
		{"custom", constant.ReadGroupChatType, constant.Custom, true},
		{"first notification type", constant.SingleChatType, constant.NotificationBegin, false},
		{"member kicked", constant.ReadGroupChatType, constant.MemberKickedNotification, false},
		{"message revoked", constant.SingleChatType, constant.MsgRevokeNotification, false},
		{"last notification type", constant.SingleChatType, constant.NotificationEnd, false},
		{"text in a system notification chat", constant.NotificationChatType, constant.Text, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rpc := &fakeMsgRPC{}
			h := NewGrpcHandler(validator.New(), &rpcli.MsgClient{MsgClient: rpc}, nil)
			data, err := proto.Marshal(&sdkws.MsgData{SendID: "alice", RecvID: "bob", GroupID: "g1", SessionType: tt.sessionType, ContentType: tt.contentType})
			require.NoError(t, err)
			_, err = h.SendMessage(context.Background(), &Req{SendID: "alice", Data: data})
			if tt.allowed {
				require.NoError(t, err)
				require.Len(t, rpc.sent, 1)
				return
			}
			require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
			require.Empty(t, rpc.sent)
		})
	}
}
