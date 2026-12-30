package conversation

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	pbconversation "github.com/openimsdk/protocol/conversation"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
)

// These tests pin down which conversations a user may create or change with SetConversations.

type fakeConversationDB struct {
	controller.ConversationDatabase
	existing map[string]string // owner -> conversation ID
	saved    []string          // owners whose conversation was created or changed
	private  []*model.Conversation
}

func (f *fakeConversationDB) FindConversations(_ context.Context, ownerUserID string, ids []string) ([]*model.Conversation, error) {
	if len(ids) == 1 && f.existing[ownerUserID] == ids[0] {
		return []*model.Conversation{{OwnerUserID: ownerUserID, ConversationID: ids[0]}}, nil
	}
	return nil, nil
}

func (f *fakeConversationDB) SetUsersConversationFieldTx(_ context.Context, userIDs []string, _ *model.Conversation, _ map[string]any) error {
	f.saved = append(f.saved, userIDs...)
	return nil
}

func (f *fakeConversationDB) SyncPeerUserPrivateConversationTx(_ context.Context, conversations []*model.Conversation) error {
	f.private = append(f.private, conversations...)
	return nil
}

type fakeGroupRPC struct{ pbgroup.GroupClient }

func (fakeGroupRPC) GetGroupMemberUserIDs(ctx context.Context, in *pbgroup.GetGroupMemberUserIDsReq, _ ...grpc.CallOption) (*pbgroup.GetGroupMemberUserIDsResp, error) {
	members := []string{"alice", "bob"}
	if in.GroupID != "g1" {
		members = nil
	}
	if err := authverify.CheckAccessIn(ctx, members...); err != nil { // same check as the group service
		return nil, err
	}
	return &pbgroup.GetGroupMemberUserIDsResp{UserIDs: members}, nil
}

func newConversationServer(existing map[string]string) (*conversationServer, *fakeConversationDB) {
	db := &fakeConversationDB{existing: existing}
	return &conversationServer{
		conversationDatabase: db,
		groupClient:          &rpcli.GroupClient{GroupClient: fakeGroupRPC{}},
		conversationNotificationSender: &ConversationNotificationSender{notification.NewNotificationSender(&config.Notification{},
			notification.WithLocalSendMsg(func(context.Context, *msg.SendMsgReq) (*msg.SendMsgResp, error) { return &msg.SendMsgResp{}, nil }))},
	}, db
}

func pin(userID, conversationID string, conversationType int32, peerID, groupID string) *pbconversation.SetConversationsReq {
	return &pbconversation.SetConversationsReq{UserIDs: []string{userID}, Conversation: &pbconversation.ConversationReq{
		ConversationID: conversationID, ConversationType: conversationType, UserID: peerID, GroupID: groupID, IsPinned: wrapperspb.Bool(true),
	}}
}

func TestSetConversations_CreateOwn(t *testing.T) {
	const single, group, system = constant.SingleChatType, constant.ReadGroupChatType, constant.NotificationChatType
	for _, tt := range []struct {
		name    string
		req     *pbconversation.SetConversationsReq
		allowed bool
	}{
		{"single chat", pin("alice", "si_alice_bob", single, "bob", ""), true},
		{"system notifications", pin("alice", "sn_alice_system", system, "system", ""), true},
		{"group member", pin("alice", "sg_g1", group, "", "g1"), true},
		{"single chat of others", pin("mallory", "si_alice_bob", single, "bob", ""), false},
		{"single chat of others under the group type", pin("mallory", "si_alice_bob", group, "", "g1"), false},
		{"system notifications of others", pin("mallory", "sn_alice_system", system, "system", ""), false},
		{"group without membership", pin("mallory", "sg_g1", group, "", "g1"), false},
		{"group ID which does not match", pin("alice", "sg_g2", group, "", "g1"), false},
		{"unknown type", pin("alice", "si_alice_bob", 9, "bob", ""), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, db := newConversationServer(nil)
			owner := tt.req.UserIDs[0]
			_, err := s.SetConversations(mcontext.WithOpUserIDContext(context.Background(), owner), tt.req)
			if tt.allowed {
				require.NoError(t, err)
				require.Equal(t, []string{owner}, db.saved)
				return
			}
			require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
			require.Empty(t, db.saved)
		})
	}
}

// A user who left a group may still pin or mute the conversation which stayed in the list.
func TestSetConversations_ChangeExistingAfterLeavingGroup(t *testing.T) {
	s, db := newConversationServer(map[string]string{"carol": "sg_g1"})
	_, err := s.SetConversations(mcontext.WithOpUserIDContext(context.Background(), "carol"), pin("carol", "sg_g1", constant.ReadGroupChatType, "", "g1"))
	require.NoError(t, err)
	require.Equal(t, []string{"carol"}, db.saved)
}

// Other services create conversations on behalf of users with admin rights.
func TestSetConversations_InternalCallIsNotLimited(t *testing.T) {
	s, db := newConversationServer(nil)
	_, err := s.SetConversations(authverify.WithTempAdmin(context.Background()), pin("carol", "sg_g1", constant.ReadGroupChatType, "", "g1"))
	require.NoError(t, err)
	require.Equal(t, []string{"carol"}, db.saved)
}

// Private chat also changes the conversation of the peer, so the peer must belong to the conversation.
func TestSetConversations_PrivateChatOnlyReachesThePeer(t *testing.T) {
	private := func(peerID string) *pbconversation.SetConversationsReq {
		return &pbconversation.SetConversationsReq{UserIDs: []string{"alice"}, Conversation: &pbconversation.ConversationReq{
			ConversationID: "si_alice_bob", ConversationType: constant.SingleChatType, UserID: peerID, IsPrivateChat: wrapperspb.Bool(true),
		}}
	}
	ctx := mcontext.WithOpUserIDContext(context.Background(), "alice")
	s, db := newConversationServer(map[string]string{"alice": "si_alice_bob"})
	_, err := s.SetConversations(ctx, private("bob"))
	require.NoError(t, err)
	require.Len(t, db.private, 1)

	s, db = newConversationServer(map[string]string{"alice": "si_alice_bob"})
	_, err = s.SetConversations(ctx, private("carol"))
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	require.Empty(t, db.private)
}
