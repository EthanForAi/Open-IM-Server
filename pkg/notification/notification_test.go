package notification

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/msgprocessor"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/mq/memamq"
)

type noteRecorder struct {
	*NotificationSender
	sent []*sdkws.MsgData
	ctx  context.Context
	err  error
}

func newNoteRecorder(conf *config.Notification, opts ...NotificationSenderOptions) *noteRecorder {
	r := &noteRecorder{}
	opts = append([]NotificationSenderOptions{WithQueue(memamq.NewMemoryQueue(1, 16)), WithLocalSendMsg(func(ctx context.Context, req *msg.SendMsgReq) (*msg.SendMsgResp, error) {
		r.ctx = ctx
		r.sent = append(r.sent, req.MsgData)
		return &msg.SendMsgResp{}, r.err
	})}, opts...)
	r.NotificationSender = NewNotificationSender(conf, opts...)
	return r
}

// done waits until everything in the queue was sent.
func (r *noteRecorder) done() []*sdkws.MsgData {
	r.queue.Stop()
	return r.sent
}

func TestNotification_Message(t *testing.T) {
	conf := &config.Notification{}
	conf.FriendApplicationAdded.OfflinePush.Title = "Title"
	conf.FriendApplicationAdded.OfflinePush.Desc = "Desc"
	conf.FriendApplicationAdded.OfflinePush.Ext = "Ext"
	r := newNoteRecorder(conf)
	before := time.Now().UnixMilli()
	r.Notification(context.Background(), "alice", "bob", constant.FriendApplicationNotification,
		&sdkws.FriendApplicationTips{FromToUserID: &sdkws.FromToUserID{FromUserID: "alice", ToUserID: "bob"}})
	sent := r.done()
	require.Len(t, sent, 1)
	m := sent[0]
	require.Equal(t, []string{"alice", "bob", ""}, []string{m.SendID, m.RecvID, m.GroupID})
	require.Equal(t, int32(constant.SysMsgType), m.MsgFrom)
	require.Equal(t, int32(constant.FriendApplicationNotification), m.ContentType)
	require.Equal(t, int32(constant.SingleChatType), m.SessionType)
	require.NotEmpty(t, m.ClientMsgID)
	require.GreaterOrEqual(t, m.CreateTime, before)
	require.Empty(t, m.SenderNickname)
	require.Equal(t, []string{"Title", "Desc", "Ext"}, []string{m.OfflinePushInfo.Title, m.OfflinePushInfo.Desc, m.OfflinePushInfo.Ex})

	var elem sdkws.NotificationElem
	require.NoError(t, json.Unmarshal(m.Content, &elem))
	var tips sdkws.FriendApplicationTips
	require.NoError(t, json.Unmarshal([]byte(elem.Detail), &tips))
	require.Equal(t, "bob", tips.FromToUserID.ToUserID)
}

func TestNotification_ClientMsgIDsDiffer(t *testing.T) {
	r := newNoteRecorder(&config.Notification{})
	for i := 0; i < 10; i++ {
		r.Notification(context.Background(), "a", "b", constant.BlackAddedNotification, &sdkws.BlackAddedTips{})
	}
	seen := map[string]bool{}
	for _, m := range r.done() {
		seen[m.ClientMsgID] = true
	}
	require.Len(t, seen, 10)
}

func TestNotification_SessionTypes(t *testing.T) {
	groupTypes := []int32{constant.GroupCreatedNotification, constant.GroupInfoSetNotification, constant.MemberQuitNotification,
		constant.GroupOwnerTransferredNotification, constant.MemberKickedNotification, constant.MemberInvitedNotification, constant.MemberEnterNotification,
		constant.GroupDismissedNotification, constant.GroupMutedNotification, constant.GroupCancelMutedNotification, constant.GroupMemberMutedNotification,
		constant.GroupMemberCancelMutedNotification, constant.GroupMemberInfoSetNotification, constant.GroupMemberSetToAdminNotification,
		constant.GroupMemberSetToOrdinaryUserNotification, constant.GroupInfoSetAnnouncementNotification, constant.GroupInfoSetNameNotification}
	userTypes := []int32{constant.JoinGroupApplicationNotification, constant.GroupApplicationAcceptedNotification, constant.GroupApplicationRejectedNotification,
		constant.UserInfoUpdatedNotification, constant.UserStatusChangeNotification, constant.FriendApplicationNotification, constant.FriendApplicationApprovedNotification,
		constant.FriendApplicationRejectedNotification, constant.FriendAddedNotification, constant.FriendDeletedNotification, constant.FriendRemarkSetNotification,
		constant.BlackAddedNotification, constant.BlackDeletedNotification, constant.FriendInfoUpdatedNotification, constant.FriendsInfoUpdateNotification,
		constant.ConversationChangeNotification, constant.ConversationUnreadNotification, constant.ConversationPrivateChatNotification, constant.DeleteMsgsNotification,
		constant.UserCommandAddNotification, constant.UserCommandUpdateNotification, constant.UserCommandDeleteNotification, constant.ConversationDeleteNotification}
	r := newNoteRecorder(&config.Notification{})
	require.Len(t, r.sessionTypeConf, len(groupTypes)+len(userTypes))
	for _, contentType := range groupTypes {
		r.send(context.Background(), "a", "target", contentType, r.sessionTypeConf[contentType], &sdkws.TipsComm{})
	}
	for _, m := range r.sent {
		require.Equal(t, int32(constant.ReadGroupChatType), m.SessionType, m.ContentType)
		require.Equal(t, []string{"target", "target"}, []string{m.GroupID, m.RecvID})
	}
	r.sent = nil
	for _, contentType := range userTypes {
		r.send(context.Background(), "a", "target", contentType, r.sessionTypeConf[contentType], &sdkws.TipsComm{})
	}
	for _, m := range r.sent {
		require.Equal(t, int32(constant.SingleChatType), m.SessionType, m.ContentType)
		require.Equal(t, []string{"", "target"}, []string{m.GroupID, m.RecvID})
	}
	r.done()
}

// SendMsg refuses session type 0, so other devices would never be told.
func TestNotification_SyncOfOwnDevicesIsASingleChat(t *testing.T) {
	r := newNoteRecorder(&config.Notification{})
	types := []int32{constant.UserCommandAddNotification, constant.UserCommandUpdateNotification, constant.UserCommandDeleteNotification, constant.ConversationDeleteNotification}
	for _, contentType := range types {
		r.Notification(context.Background(), "a", "a", contentType, &sdkws.TipsComm{})
	}
	sent := r.done()
	require.Len(t, sent, len(types))
	for _, m := range sent {
		require.Equal(t, int32(constant.SingleChatType), m.SessionType, m.ContentType)
	}
}

func TestNotification_Options(t *testing.T) {
	yes, no := true, false
	conf := func(level int, sendMsg, push bool) *config.Notification {
		c := &config.Notification{}
		c.GroupCreated.ReliabilityLevel, c.GroupCreated.IsSendMsg, c.GroupCreated.OfflinePush.Enable = level, sendMsg, push
		return c
	}
	type on struct{ sendMsg, unread, stored, push bool }
	for _, tt := range []struct {
		name        string
		conf        *config.Notification
		sendMessage *bool
		want        on
	}{
		{"unreliable", conf(constant.UnreliableNotification, false, false), nil, on{}},
		{"reliable", conf(constant.ReliableNotificationNoMsg, false, false), nil, on{stored: true}},
		{"offline push", conf(constant.UnreliableNotification, false, true), nil, on{push: true}},
		{"shown as a message", conf(constant.ReliableNotificationNoMsg, true, false), nil, on{stored: true, sendMsg: true, unread: true}},
		{"caller turns the message on", conf(constant.ReliableNotificationNoMsg, false, false), &yes, on{stored: true, sendMsg: true, unread: true}},
		{"caller turns the message off", conf(constant.ReliableNotificationNoMsg, true, false), &no, on{stored: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newNoteRecorder(tt.conf)
			r.Notification(context.Background(), "a", "g", constant.GroupCreatedNotification, &sdkws.GroupCreatedTips{}, WithSendMessage(tt.sendMessage))
			o := msgprocessor.Options(r.done()[0].Options)
			require.Equal(t, tt.want, on{o.IsSendMsg(), o.IsUnreadCount(), o.IsHistory(), o.IsOfflinePush()})
			require.Equal(t, o.IsHistory(), o.IsPersistent())
			require.False(t, o.IsNotNotification())
			require.True(t, o.IsSenderSync())
		})
	}
}

func TestNotification_OptionsByContentType(t *testing.T) {
	for _, tt := range []struct {
		name           string
		contentType    int32
		sendID, recvID string
		stored, sync   bool
	}{
		{"read receipt for the peer", constant.HasReadReceipt, "a", "b", true, true},
		{"read receipt for own devices", constant.HasReadReceipt, "a", "a", false, true},
		{"revoke", constant.MsgRevokeNotification, "a", "b", true, true},
		{"delete", constant.DeleteMsgsNotification, "a", "a", true, true},
		{"modify", constant.ModifyMessageNotification, "a", "b", true, true},
		{"stream", constant.StreamMsgNotification, "a", "b", false, true},
		{"online status", constant.UserStatusChangeNotification, "a", "b", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newNoteRecorder(&config.Notification{})
			r.NotificationWithSessionType(context.Background(), tt.sendID, tt.recvID, tt.contentType, constant.SingleChatType, &sdkws.TipsComm{})
			o := msgprocessor.Options(r.done()[0].Options)
			require.Equal(t, tt.stored, o.IsHistory())
			require.Equal(t, tt.sync, o.IsSenderSync())
			require.False(t, o.IsOfflinePush())
		})
	}
}

func TestNotification_SenderInfo(t *testing.T) {
	var asked []string
	var fail error
	getUser := func(_ context.Context, userID string) (*sdkws.UserInfo, error) {
		asked = append(asked, userID)
		return &sdkws.UserInfo{Nickname: "Alice", FaceURL: "a.png"}, fail
	}
	r := newNoteRecorder(&config.Notification{}, WithUserRpcClient(getUser))
	r.send(context.Background(), "alice", "g", constant.GroupInfoSetNotification, constant.ReadGroupChatType, &sdkws.TipsComm{})
	require.Empty(t, asked, "only when the caller wants it")
	r.send(context.Background(), "alice", "g", constant.GroupInfoSetNotification, constant.ReadGroupChatType, &sdkws.TipsComm{}, WithRpcGetUserName())
	require.Equal(t, []string{"alice"}, asked)
	require.Len(t, r.sent, 2)
	require.Equal(t, []string{"Alice", "a.png"}, []string{r.sent[1].SenderNickname, r.sent[1].SenderFaceURL})

	fail = errors.New("user service is down")
	r.send(context.Background(), "alice", "g", constant.GroupInfoSetNotification, constant.ReadGroupChatType, &sdkws.TipsComm{}, WithRpcGetUserName())
	require.Len(t, r.sent, 2, "not sent without the name")
	r.done()

	r = newNoteRecorder(&config.Notification{}) // no client
	r.Notification(context.Background(), "alice", "g", constant.GroupInfoSetNotification, &sdkws.TipsComm{}, WithRpcGetUserName())
	require.Len(t, r.done(), 1)
}

// The request that caused the notification is usually finished before the queue gets to it.
func TestNotification_SurvivesCanceledRequest(t *testing.T) {
	type key struct{}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key{}, "op"))
	r := newNoteRecorder(&config.Notification{})
	r.NotificationSender.sendMsg = func(ctx context.Context, req *msg.SendMsgReq) (*msg.SendMsgResp, error) {
		require.NoError(t, ctx.Err())
		require.Equal(t, "op", ctx.Value(key{}))
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.InDelta(t, 5, time.Until(deadline).Seconds(), 2)
		r.sent = append(r.sent, req.MsgData)
		return nil, nil
	}
	cancel()
	r.Notification(ctx, "a", "b", constant.BlackAddedNotification, &sdkws.BlackAddedTips{})
	require.Len(t, r.done(), 1)
}

func TestNotification_FailuresDoNotStopTheQueue(t *testing.T) {
	r := newNoteRecorder(&config.Notification{})
	r.err = errors.New("message service is down")
	r.Notification(context.Background(), "a", "b", constant.BlackAddedNotification, &sdkws.BlackAddedTips{})
	r.Notification(context.Background(), "a", "c", constant.BlackAddedNotification, &sdkws.BlackAddedTips{})
	require.Len(t, r.done(), 2)
	r.Notification(context.Background(), "a", "d", constant.BlackAddedNotification, &sdkws.BlackAddedTips{}) // stopped: dropped
	require.Len(t, r.sent, 2)
}

func TestNewNotificationSender_DefaultQueue(t *testing.T) {
	sent := make(chan string, 1)
	s := NewNotificationSender(&config.Notification{}, WithRpcClient(func(_ context.Context, req *msg.SendMsgReq) (*msg.SendMsgResp, error) {
		sent <- req.MsgData.RecvID
		return nil, nil
	}))
	t.Cleanup(s.queue.Stop)
	s.Notification(context.Background(), "a", "b", constant.BlackAddedNotification, &sdkws.BlackAddedTips{})
	select {
	case recvID := <-sent:
		require.Equal(t, "b", recvID)
	case <-time.After(5 * time.Second):
		t.Fatal("not sent")
	}
}
