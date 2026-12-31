package msg

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/rpccache"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	pbconv "github.com/openimsdk/protocol/conversation"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// These tests pin down who may read and delete stored messages. They run the real message database code on top of
// fake storage. Every conversation holds seqs 1 to 5, sent by alice (odd) and bob (even).

const storedMaxSeq = 5

func storedMsg(seq int64) *model.MsgInfoModel {
	sender := "alice"
	if seq%2 == 0 {
		sender = "bob"
	}
	return &model.MsgInfoModel{Msg: &model.MsgDataModel{SendID: sender, Seq: seq, ContentType: constant.Text, Content: "private"}}
}

type fakeMsgCache struct{ cache.MsgCache }

func (fakeMsgCache) GetMessageBySeqs(_ context.Context, _ string, seqs []int64) ([]*model.MsgInfoModel, error) {
	var res []*model.MsgInfoModel
	for _, seq := range seqs {
		res = append(res, storedMsg(seq))
	}
	return res, nil
}

type fakeMsgDoc struct{ database.Msg }

func (fakeMsgDoc) GetLastMessage(context.Context, string) (*model.MsgInfoModel, error) {
	return storedMsg(storedMaxSeq), nil
}

type fakeSeqUser struct{ cache.SeqUser }

func (fakeSeqUser) GetUserMinSeq(context.Context, string, string) (int64, error) { return 0, nil }
func (fakeSeqUser) GetUserMaxSeq(context.Context, string, string) (int64, error) { return 0, nil }

type fakeSeqConversation struct{ cache.SeqConversationCache }

func (fakeSeqConversation) GetMinSeq(context.Context, string) (int64, error) { return 0, nil }
func (fakeSeqConversation) GetMaxSeq(context.Context, string) (int64, error) {
	return storedMaxSeq, nil
}

type fakeStreamDB struct{ controller.StreamMsgDatabase }

func (fakeStreamDB) GetStreamMsg(context.Context, string, string) (*cache.StreamMsg, error) {
	return &cache.StreamMsg{SendUserID: "alice", Packets: map[int64]string{0: "private"}, End: true}, nil
}

// recordingDB records deletions and leaves reading to the real database code.
type recordingDB struct {
	controller.CommonMsgDatabase
	deletedForAll  []int64
	deletedForSelf []int64
	clearedForAll  []string
	clearedForSelf []string
}

func (r *recordingDB) DeleteMsgsPhysicalBySeqs(_ context.Context, _ string, seqs []int64) error {
	r.deletedForAll = append(r.deletedForAll, seqs...)
	return nil
}

func (r *recordingDB) DeleteUserMsgsBySeqs(_ context.Context, _, _ string, seqs []int64) error {
	r.deletedForSelf = append(r.deletedForSelf, seqs...)
	return nil
}

func (r *recordingDB) GetMaxSeqs(_ context.Context, ids []string) (map[string]int64, error) {
	res := make(map[string]int64)
	for _, id := range ids {
		res[id] = storedMaxSeq
	}
	return res, nil
}

func (r *recordingDB) SetMinSeqs(_ context.Context, seqs map[string]int64) error {
	for id := range seqs {
		r.clearedForAll = append(r.clearedForAll, id)
	}
	return nil
}

func (r *recordingDB) SetUserConversationsMinSeqs(_ context.Context, _ string, seqs map[string]int64) error {
	for id := range seqs {
		r.clearedForSelf = append(r.clearedForSelf, id)
	}
	return nil
}

func (r *recordingDB) UserSetHasReadSeqs(context.Context, string, map[string]int64) error { return nil }

// ownedConversations answers the conversation RPC. The key is the user and the values are their conversation IDs.
type ownedConversations struct {
	pbconv.ConversationClient
	rows map[string][]string
}

func (o ownedConversations) find(userID, conversationID string) *pbconv.Conversation {
	for _, id := range o.rows[userID] {
		if id == conversationID {
			c := &pbconv.Conversation{ConversationID: id, OwnerUserID: userID, ConversationType: constant.SingleChatType, UserID: "peer"}
			if id == "sg_g1" {
				c.ConversationType, c.UserID, c.GroupID = constant.ReadGroupChatType, "", "g1"
			}
			return c
		}
	}
	return nil
}

func (o ownedConversations) GetConversation(_ context.Context, in *pbconv.GetConversationReq, _ ...grpc.CallOption) (*pbconv.GetConversationResp, error) {
	if c := o.find(in.OwnerUserID, in.ConversationID); c != nil {
		return &pbconv.GetConversationResp{Conversation: c}, nil
	}
	return nil, errs.ErrRecordNotFound.Wrap()
}

func (o ownedConversations) GetConversations(_ context.Context, in *pbconv.GetConversationsReq, _ ...grpc.CallOption) (*pbconv.GetConversationsResp, error) {
	resp := &pbconv.GetConversationsResp{}
	for _, id := range in.ConversationIDs {
		if c := o.find(in.OwnerUserID, id); c != nil {
			resp.Conversations = append(resp.Conversations, c)
		}
	}
	return resp, nil
}

func (o ownedConversations) SetConversationMinSeq(context.Context, *pbconv.SetConversationMinSeqReq, ...grpc.CallOption) (*pbconv.SetConversationMinSeqResp, error) {
	return &pbconv.SetConversationMinSeqResp{}, nil
}

// newStoredServer has group g1 with owner alice, admin adam and member bob. Carol left the group and kept her
// conversation. Mallory is an outsider who already created conversations she has no right to.
func newStoredServer() (*msgServer, *recordingDB) {
	s, _ := newTestServer(&fakeWorld{
		groupInfo: &sdkws.GroupInfo{GroupID: "g1"},
		groupUsers: map[string]*sdkws.GroupMemberFullInfo{
			"alice": {UserID: "alice", RoleLevel: constant.GroupOwner},
			"adam":  {UserID: "adam", RoleLevel: constant.GroupAdmin},
			"bob":   {UserID: "bob", RoleLevel: constant.GroupOrdinaryUsers},
		},
	})
	db := &recordingDB{CommonMsgDatabase: controller.NewCommonMsgDatabase(fakeMsgDoc{}, fakeMsgCache{}, fakeSeqUser{}, fakeSeqConversation{}, nil)}
	conv := &rpcli.ConversationClient{ConversationClient: ownedConversations{rows: map[string][]string{
		"alice":    {"si_alice_bob", "sn_alice_system", "sg_g1"},
		"bob":      {"si_alice_bob", "sg_g1"},
		"adam":     {"sg_g1"},
		"carol":    {"sg_g1"},
		"carol_x":  {"si_carol_x_dave"},
		"imAdmin":  {"si_alice_bob", "sn_alice_system", "sg_g1"},
		"mallory":  {"si_alice_bob", "sn_alice_system"},
		"alice_bo": {"si_alice_bob"},
	}}}
	s.MsgDatabase = db
	s.StreamMsgDatabase = fakeStreamDB{}
	s.conversationClient = conv
	s.ConversationLocalCache = rpccache.NewConversationLocalCache(conv, &config.LocalCache{}, nil)
	s.notificationSender = notification.NewNotificationSender(&config.Notification{}, notification.WithLocalSendMsg(
		func(context.Context, *pbmsg.SendMsgReq) (*pbmsg.SendMsgResp, error) { return &pbmsg.SendMsgResp{}, nil }))
	return s, db
}

func asAdmin(userID string) context.Context {
	return authverify.WithIMAdminUserIDs(as(userID), []string{"imAdmin"})
}

// readers are all requests which return stored messages of a conversation.
var readers = map[string]func(s *msgServer, ctx context.Context, userID, conversationID string) (int, error){
	"PullMessageBySeqs": func(s *msgServer, ctx context.Context, userID, id string) (int, error) {
		resp, err := s.PullMessageBySeqs(ctx, &sdkws.PullMessageBySeqsReq{UserID: userID,
			SeqRanges: []*sdkws.SeqRange{{ConversationID: id, Begin: 1, End: 2, Num: 2}}})
		return len(resp.GetMsgs()[id].GetMsgs()) + len(resp.GetNotificationMsgs()[id].GetMsgs()), err
	},
	"GetSeqMessage": func(s *msgServer, ctx context.Context, userID, id string) (int, error) {
		resp, err := s.GetSeqMessage(ctx, &pbmsg.GetSeqMessageReq{UserID: userID,
			Conversations: []*pbmsg.ConversationSeqs{{ConversationID: id, Seqs: []int64{1, 2}}}})
		return len(resp.GetMsgs()[id].GetMsgs()) + len(resp.GetNotificationMsgs()[id].GetMsgs()), err
	},
	"GetLastMessage": func(s *msgServer, ctx context.Context, userID, id string) (int, error) {
		resp, err := s.GetLastMessage(ctx, &pbmsg.GetLastMessageReq{UserID: userID, ConversationIDs: []string{id}})
		return len(resp.GetMsgs()), err
	},
}

func TestReadMessages_OwnConversations(t *testing.T) {
	for name, read := range readers {
		for _, tt := range []struct{ userID, conversationID string }{
			{"alice", "si_alice_bob"},
			{"bob", "si_alice_bob"},
			{"carol_x", "si_carol_x_dave"}, // user IDs may contain the separator
			{"alice", "sn_alice_system"},
			{"alice", "n_alice_bob"},
			{"alice", "n_alice_alice"},
			{"bob", "sg_g1"},
			{"bob", "n_g1"},
			{"carol", "sg_g1"}, // keeps the history from before she left
			{"carol", "n_g1"},
			{"imAdmin", "si_alice_bob"},
			{"imAdmin", "n_g1"},
		} {
			t.Run(name+"/"+tt.userID+"/"+tt.conversationID, func(t *testing.T) {
				s, _ := newStoredServer()
				n, err := read(s, asAdmin(tt.userID), tt.userID, tt.conversationID)
				require.NoError(t, err)
				require.NotZero(t, n)
			})
		}
	}
}

func TestReadMessages_OthersConversationsAreHidden(t *testing.T) {
	for name, read := range readers {
		for _, tt := range []struct{ userID, conversationID string }{
			{"mallory", "si_alice_bob"},
			{"alice_bo", "si_alice_bob"},    // a prefix of the conversation ID is not a participant
			{"mallory", "si_mallory_a_zoe"}, // the chat of mallory_a and zoe
			{"mallory", "sn_alice_system"},
			{"mallory", "n_alice_bob"},
			{"mallory", "n_alice_alice"},
			{"mallory", "sg_g1"},
			{"mallory", "n_g1"},
			{"mallory", "unknown"},
		} {
			t.Run(name+"/"+tt.userID+"/"+tt.conversationID, func(t *testing.T) {
				s, _ := newStoredServer()
				n, _ := read(s, asAdmin(tt.userID), tt.userID, tt.conversationID)
				require.Zero(t, n)
			})
		}
	}
}

func TestReadMessages_AsAnotherUserIsRejected(t *testing.T) {
	for name, read := range readers {
		t.Run(name, func(t *testing.T) {
			s, _ := newStoredServer()
			n, err := read(s, as("mallory"), "alice", "si_alice_bob")
			require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
			require.Zero(t, n)
		})
	}
}

// A client asks for all its conversations at once. One it may not read must not hide the others.
func TestGetLastMessage_SkipsOnlyForbiddenConversations(t *testing.T) {
	s, _ := newStoredServer()
	resp, err := s.GetLastMessage(as("bob"), &pbmsg.GetLastMessageReq{UserID: "bob", ConversationIDs: []string{"si_alice_carol", "si_alice_bob"}})
	require.NoError(t, err)
	require.Len(t, resp.Msgs, 1)
	require.Contains(t, resp.Msgs, "si_alice_bob")
}

func TestGetStreamMsg_OnlyOwnConversations(t *testing.T) {
	s, _ := newStoredServer()
	req := &pbmsg.GetStreamMsgReq{ConversationID: "si_alice_bob", ClientMsgID: "c1"}
	resp, err := s.GetStreamMsg(as("bob"), req)
	require.NoError(t, err)
	require.Equal(t, []string{"private"}, resp.Packets)
	_, err = s.GetStreamMsg(as("mallory"), req)
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
}

func deleteReq(userID, conversationID string, forAll bool, seqs ...int64) *pbmsg.DeleteMsgsReq {
	return &pbmsg.DeleteMsgsReq{UserID: userID, ConversationID: conversationID, Seqs: seqs, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: forAll}}
}

func TestDeleteMsgs_ForEveryone(t *testing.T) {
	for _, tt := range []struct {
		name, userID, conversationID string
		seqs                         []int64
		allowed                      bool
	}{
		{"participant of a single chat", "alice", "si_alice_bob", []int64{1, 2}, true},
		{"group owner", "alice", "sg_g1", []int64{1, 2}, true},
		{"group admin", "adam", "sg_g1", []int64{1, 2}, true},
		{"own group messages", "bob", "sg_g1", []int64{2, 4}, true},
		{"system admin", "imAdmin", "sg_g1", []int64{1, 2}, true},
		{"group messages of others", "bob", "sg_g1", []int64{2, 3}, false},
		{"own group message and an unknown seq", "bob", "sg_g1", []int64{2, storedMaxSeq + 1}, false},
		{"former group member", "carol", "sg_g1", []int64{1}, false},
		{"stranger to a single chat", "mallory", "si_alice_bob", []int64{1, 2}, false},
		{"stranger to a group", "mallory", "sg_g1", []int64{1}, false},
		{"notifications of a group", "bob", "n_g1", []int64{2}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, db := newStoredServer()
			_, err := s.DeleteMsgs(asAdmin(tt.userID), deleteReq(tt.userID, tt.conversationID, true, tt.seqs...))
			if tt.allowed {
				require.NoError(t, err)
				require.Equal(t, tt.seqs, db.deletedForAll)
				return
			}
			require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
			require.Empty(t, db.deletedForAll)
		})
	}
}

func TestDeleteMsgs_ForSelfNeedsNoRole(t *testing.T) {
	s, db := newStoredServer()
	_, err := s.DeleteMsgs(as("bob"), deleteReq("bob", "sg_g1", false, 1, 2, 3))
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3}, db.deletedForSelf)
	require.Empty(t, db.deletedForAll)
}

func TestClearConversationsMsg_ForEveryone(t *testing.T) {
	for _, tt := range []struct {
		name, userID string
		ids          []string
		allowed      bool
	}{
		{"participant of a single chat", "bob", []string{"si_alice_bob"}, true},
		{"group owner", "alice", []string{"sg_g1"}, true},
		{"group admin", "adam", []string{"sg_g1"}, true},
		{"ordinary group member", "bob", []string{"si_alice_bob", "sg_g1"}, false},
		{"former group member", "carol", []string{"sg_g1"}, false},
		{"stranger with a foreign conversation", "mallory", []string{"si_alice_bob"}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, db := newStoredServer()
			_, err := s.ClearConversationsMsg(as(tt.userID), &pbmsg.ClearConversationsMsgReq{UserID: tt.userID,
				ConversationIDs: tt.ids, DeleteSyncOpt: &pbmsg.DeleteSyncOpt{IsSyncOther: true}})
			if tt.allowed {
				require.NoError(t, err)
				require.ElementsMatch(t, tt.ids, db.clearedForAll)
				return
			}
			require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
			require.Empty(t, db.clearedForAll)
		})
	}
}

func TestClearConversationsMsg_ForSelfNeedsNoRole(t *testing.T) {
	s, db := newStoredServer()
	_, err := s.ClearConversationsMsg(as("bob"), &pbmsg.ClearConversationsMsgReq{UserID: "bob", ConversationIDs: []string{"sg_g1"}})
	require.NoError(t, err)
	require.Equal(t, []string{"sg_g1"}, db.clearedForSelf)
	require.Empty(t, db.clearedForAll)
}
