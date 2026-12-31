package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/db/pagination"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq/memamq"
)

// Shared fakes of the conversation server tests. Every fake method fails when an error is registered under its name.

var errConvStub = errors.New("dependency is down")

type convStubFailures map[string]error

type convFieldUpdate struct {
	userIDs        []string
	conversationID string
	fields         map[string]any
}

type convFieldUpsert struct {
	userIDs      []string
	conversation *model.Conversation
	fields       map[string]any
}

type convStubDB struct {
	controller.ConversationDatabase
	fail convStubFailures

	conversations map[string][]*model.Conversation // by owner
	notReceive    []string
	notNotify     []string
	pinned        []string
	random        []*model.Conversation
	hash          uint64
	maxVersion    *model.VersionLog
	changes       *model.VersionLog

	updates    []convFieldUpdate
	upserts    []convFieldUpsert
	private    []*model.Conversation
	created    []*model.Conversation
	replaced   map[string][]*model.Conversation
	groupUsers []string
	groupConv  *model.Conversation
	userFields map[string]map[string]any
	deleted    map[string][]string
	randomArgs []int64
	versionReq []uint
}

func (d *convStubDB) FindConversations(_ context.Context, owner string, ids []string) ([]*model.Conversation, error) {
	var res []*model.Conversation
	for _, id := range ids {
		for _, c := range d.conversations[owner] {
			if c.ConversationID == id {
				res = append(res, c)
			}
		}
	}
	return res, d.fail["FindConversations"]
}

func (d *convStubDB) GetUserAllConversation(_ context.Context, owner string) ([]*model.Conversation, error) {
	return d.conversations[owner], d.fail["GetUserAllConversation"]
}

func (d *convStubDB) GetConversationIDs(_ context.Context, owner string) ([]string, error) {
	var ids []string
	for _, c := range d.conversations[owner] {
		ids = append(ids, c.ConversationID)
	}
	return ids, d.fail["GetConversationIDs"]
}

func (d *convStubDB) GetUserConversationIDsHash(context.Context, string) (uint64, error) {
	return d.hash, d.fail["GetUserConversationIDsHash"]
}

func (d *convStubDB) GetOwnerConversation(_ context.Context, owner string, p pagination.Pagination) (int64, []*model.Conversation, error) {
	all := d.conversations[owner]
	start := min(int((p.GetPageNumber()-1)*p.GetShowNumber()), len(all))
	end := min(start+int(p.GetShowNumber()), len(all))
	return int64(len(all)), all[start:end], d.fail["GetOwnerConversation"]
}

func (d *convStubDB) GetNotNotifyConversationIDs(context.Context, string) ([]string, error) {
	return d.notNotify, d.fail["GetNotNotifyConversationIDs"]
}

func (d *convStubDB) GetPinnedConversationIDs(context.Context, string) ([]string, error) {
	return d.pinned, d.fail["GetPinnedConversationIDs"]
}

func (d *convStubDB) GetConversationNotReceiveMessageUserIDs(context.Context, string) ([]string, error) {
	return d.notReceive, d.fail["GetConversationNotReceiveMessageUserIDs"]
}

func (d *convStubDB) UpdateUsersConversationField(_ context.Context, userIDs []string, id string, fields map[string]any) error {
	if err := d.fail["UpdateUsersConversationField"]; err != nil {
		return err
	}
	d.updates = append(d.updates, convFieldUpdate{userIDs, id, fields})
	return nil
}

func (d *convStubDB) SetUsersConversationFieldTx(_ context.Context, userIDs []string, c *model.Conversation, fields map[string]any) error {
	if err := d.fail["SetUsersConversationFieldTx"]; err != nil {
		return err
	}
	saved := *c
	d.upserts = append(d.upserts, convFieldUpsert{userIDs, &saved, fields})
	return nil
}

func (d *convStubDB) SyncPeerUserPrivateConversationTx(_ context.Context, conversations []*model.Conversation) error {
	if err := d.fail["SyncPeerUserPrivateConversationTx"]; err != nil {
		return err
	}
	d.private = append(d.private, conversations...)
	return nil
}

func (d *convStubDB) SetUserConversations(_ context.Context, owner string, conversations []*model.Conversation) error {
	if err := d.fail["SetUserConversations"]; err != nil {
		return err
	}
	if d.replaced == nil {
		d.replaced = map[string][]*model.Conversation{}
	}
	d.replaced[owner] = append(d.replaced[owner], conversations...)
	return nil
}

func (d *convStubDB) CreateConversation(_ context.Context, conversations []*model.Conversation) error {
	if err := d.fail["CreateConversation"]; err != nil {
		return err
	}
	for _, c := range conversations {
		if err := d.fail["CreateConversation "+c.OwnerUserID]; err != nil {
			return err
		}
		saved := *c
		d.created = append(d.created, &saved)
	}
	return nil
}

func (d *convStubDB) CreateGroupChatConversation(_ context.Context, _ string, userIDs []string, c *model.Conversation) error {
	if err := d.fail["CreateGroupChatConversation"]; err != nil {
		return err
	}
	saved := *c
	d.groupUsers, d.groupConv = userIDs, &saved
	return nil
}

func (d *convStubDB) UpdateUserConversations(_ context.Context, userID string, fields map[string]any) error {
	if err := d.fail["UpdateUserConversations"]; err != nil {
		return err
	}
	if d.userFields == nil {
		d.userFields = map[string]map[string]any{}
	}
	d.userFields[userID] = fields
	return nil
}

func (d *convStubDB) DeleteUsersConversations(_ context.Context, userID string, ids []string) error {
	if err := d.fail["DeleteUsersConversations"]; err != nil {
		return err
	}
	if d.deleted == nil {
		d.deleted = map[string][]string{}
	}
	d.deleted[userID] = append(d.deleted[userID], ids...)
	return nil
}

func (d *convStubDB) FindRandConversation(_ context.Context, ts int64, limit int) ([]*model.Conversation, error) {
	d.randomArgs = []int64{ts, int64(limit)}
	return d.random, d.fail["FindRandConversation"]
}

func (d *convStubDB) FindMaxConversationUserVersionCache(context.Context, string) (*model.VersionLog, error) {
	return d.maxVersion, d.fail["FindMaxConversationUserVersionCache"]
}

func (d *convStubDB) FindConversationUserVersion(_ context.Context, _ string, version uint, _ int) (*model.VersionLog, error) {
	d.versionReq = append(d.versionReq, version)
	return d.changes, d.fail["FindConversationUserVersion"]
}

type convSeqWrite struct {
	conversationID string
	userIDs        []string
	seq            int64
}

type convStubMsg struct {
	msg.MsgClient
	fail convStubFailures

	maxSeqs   map[string]int64
	readSeqs  map[string]int64
	latest    map[string]*sdkws.MsgData
	seqByTime map[string]int64

	timeQueries map[string]int64
	maxWrites   []convSeqWrite
	minWrites   []convSeqWrite
}

func (m *convStubMsg) GetMaxSeqs(_ context.Context, in *msg.GetMaxSeqsReq, _ ...grpc.CallOption) (*msg.SeqsInfoResp, error) {
	return &msg.SeqsInfoResp{MaxSeqs: convPick(m.maxSeqs, in.ConversationIDs)}, m.fail["GetMaxSeqs"]
}

func (m *convStubMsg) GetHasReadSeqs(_ context.Context, in *msg.GetHasReadSeqsReq, _ ...grpc.CallOption) (*msg.SeqsInfoResp, error) {
	return &msg.SeqsInfoResp{MaxSeqs: convPick(m.readSeqs, in.ConversationIDs)}, m.fail["GetHasReadSeqs"]
}

func (m *convStubMsg) GetMsgByConversationIDs(_ context.Context, in *msg.GetMsgByConversationIDsReq, _ ...grpc.CallOption) (*msg.GetMsgByConversationIDsResp, error) {
	return &msg.GetMsgByConversationIDsResp{MsgDatas: convPick(m.latest, in.ConversationIDs)}, m.fail["GetMsgByConversationIDs"]
}

func (m *convStubMsg) GetLastMessage(_ context.Context, in *msg.GetLastMessageReq, _ ...grpc.CallOption) (*msg.GetLastMessageResp, error) {
	return &msg.GetLastMessageResp{Msgs: convPick(m.latest, in.ConversationIDs)}, m.fail["GetLastMessage"]
}

func (m *convStubMsg) GetLastMessageSeqByTime(_ context.Context, in *msg.GetLastMessageSeqByTimeReq, _ ...grpc.CallOption) (*msg.GetLastMessageSeqByTimeResp, error) {
	if m.timeQueries == nil {
		m.timeQueries = map[string]int64{}
	}
	m.timeQueries[in.ConversationID] = in.Time
	return &msg.GetLastMessageSeqByTimeResp{Seq: m.seqByTime[in.ConversationID]}, m.fail["GetLastMessageSeqByTime"]
}

func (m *convStubMsg) SetUserConversationMaxSeq(_ context.Context, in *msg.SetUserConversationMaxSeqReq, _ ...grpc.CallOption) (*msg.SetUserConversationMaxSeqResp, error) {
	if err := m.fail["SetUserConversationMaxSeq"]; err != nil {
		return nil, err
	}
	m.maxWrites = append(m.maxWrites, convSeqWrite{in.ConversationID, in.OwnerUserID, in.MaxSeq})
	return &msg.SetUserConversationMaxSeqResp{}, nil
}

func (m *convStubMsg) SetUserConversationsMinSeq(_ context.Context, in *msg.SetUserConversationsMinSeqReq, _ ...grpc.CallOption) (*msg.SetUserConversationsMinSeqResp, error) {
	if err := m.fail["SetUserConversationsMinSeq"]; err != nil {
		return nil, err
	}
	m.minWrites = append(m.minWrites, convSeqWrite{in.ConversationID, in.UserIDs, in.Seq})
	return &msg.SetUserConversationsMinSeqResp{}, nil
}

func convPick[T any](all map[string]T, keys []string) map[string]T {
	res := map[string]T{}
	for _, k := range keys {
		if v, ok := all[k]; ok {
			res[k] = v
		}
	}
	return res
}

type convStubUsers struct {
	pbuser.UserClient
	fail convStubFailures
}

func (u *convStubUsers) GetDesignateUsers(_ context.Context, in *pbuser.GetDesignateUsersReq, _ ...grpc.CallOption) (*pbuser.GetDesignateUsersResp, error) {
	resp := &pbuser.GetDesignateUsersResp{}
	for _, id := range in.UserIDs {
		if id == "deleted" {
			continue
		}
		resp.UsersInfo = append(resp.UsersInfo, &sdkws.UserInfo{UserID: id, Nickname: "nick-" + id, FaceURL: "face-" + id})
	}
	return resp, u.fail["GetDesignateUsers"]
}

type convStubGroups struct {
	pbgroup.GroupClient
	fail    convStubFailures
	groups  map[string]*sdkws.GroupInfo
	members map[string][]string
}

func (g *convStubGroups) GetGroupMemberUserIDs(_ context.Context, in *pbgroup.GetGroupMemberUserIDsReq, _ ...grpc.CallOption) (*pbgroup.GetGroupMemberUserIDsResp, error) {
	return &pbgroup.GetGroupMemberUserIDsResp{UserIDs: g.members[in.GroupID]}, g.fail["GetGroupMemberUserIDs"]
}

func (g *convStubGroups) GetGroupsInfo(_ context.Context, in *pbgroup.GetGroupsInfoReq, _ ...grpc.CallOption) (*pbgroup.GetGroupsInfoResp, error) {
	resp := &pbgroup.GetGroupsInfoResp{}
	for _, id := range in.GroupIDs {
		if info := g.groups[id]; info != nil {
			resp.GroupInfos = append(resp.GroupInfos, info)
		}
	}
	return resp, g.fail["GetGroupsInfo"]
}

type convSentTip struct {
	contentType int32
	sessionType int32
	from, to    string
	detail      string
}

// convHarness is a conversation server on fakes. Notifications and async webhooks are queued like in production.
type convHarness struct {
	*conversationServer
	db     *convStubDB
	msgs   *convStubMsg
	groups *convStubGroups
	fail   convStubFailures

	noticeQueue *memamq.MemoryQueue
	hookQueue   *memamq.MemoryQueue
	mu          sync.Mutex
	tips        []convSentTip
	hooks       []convHookCall
}

type convHookCall struct {
	command string
	body    map[string]any
}

// newConvHarness answers each webhook with hook(command, body); a nil hook allows everything.
func newConvHarness(t *testing.T, hook func(command string, body map[string]any) string) *convHarness {
	t.Helper()
	h := &convHarness{fail: convStubFailures{}, noticeQueue: memamq.NewMemoryQueue(1, 64), hookQueue: memamq.NewMemoryQueue(1, 64)}
	h.db = &convStubDB{fail: h.fail, conversations: map[string][]*model.Conversation{}}
	h.msgs = &convStubMsg{fail: h.fail}
	h.groups = &convStubGroups{fail: h.fail, groups: map[string]*sdkws.GroupInfo{}, members: map[string][]string{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := convHookCall{command: path.Base(r.URL.Path)}
		_ = json.NewDecoder(r.Body).Decode(&call.body)
		h.mu.Lock()
		h.hooks = append(h.hooks, call)
		h.mu.Unlock()
		answer := "{}"
		if hook != nil {
			answer = hook(call.command, call.body)
		}
		_, _ = w.Write([]byte(answer))
	}))
	t.Cleanup(func() {
		h.noticeQueue.Stop()
		h.hookQueue.Stop()
		server.Close()
	})
	send := func(_ context.Context, req *msg.SendMsgReq) (*msg.SendMsgResp, error) {
		var elem sdkws.NotificationElem
		_ = json.Unmarshal(req.MsgData.Content, &elem)
		h.mu.Lock()
		defer h.mu.Unlock()
		h.tips = append(h.tips, convSentTip{req.MsgData.ContentType, req.MsgData.SessionType, req.MsgData.SendID, req.MsgData.RecvID, elem.Detail})
		return &msg.SendMsgResp{}, h.fail["SendMsg"]
	}
	h.conversationServer = &conversationServer{
		conversationDatabase: h.db,
		config:               &Config{},
		webhookClient:        webhook.NewWebhookClient(server.URL, h.hookQueue),
		userClient:           &rpcli.UserClient{UserClient: &convStubUsers{fail: h.fail}},
		msgClient:            &rpcli.MsgClient{MsgClient: h.msgs},
		groupClient:          &rpcli.GroupClient{GroupClient: h.groups},
		conversationNotificationSender: &ConversationNotificationSender{notification.NewNotificationSender(&config.Notification{},
			notification.WithLocalSendMsg(send), notification.WithQueue(h.noticeQueue))},
	}
	return h
}

// sentTips waits for the queued notifications and returns them. The server cannot send any more afterwards.
func (h *convHarness) sentTips() []convSentTip {
	h.noticeQueue.Stop()
	return h.tips
}

// sentHooks waits for the queued async webhooks and returns all calls. The server cannot send async ones afterwards.
func (h *convHarness) sentHooks(command string) []map[string]any {
	h.hookQueue.Stop()
	h.mu.Lock()
	defer h.mu.Unlock()
	var res []map[string]any
	for _, c := range h.hooks {
		if c.command == command {
			res = append(res, c.body)
		}
	}
	return res
}

func (h *convHarness) own(owner string, conversations ...*model.Conversation) {
	for _, c := range conversations {
		c.OwnerUserID = owner
	}
	h.db.conversations[owner] = append(h.db.conversations[owner], conversations...)
}

func convAs(userID string) context.Context {
	return authverify.WithIMAdminUserIDs(mcontext.WithOpUserIDContext(context.Background(), userID), []string{"imAdmin"})
}

func requireConvTip(t *testing.T, tip convSentTip, contentType int32, from, to string, want map[string]any) {
	t.Helper()
	require.Equal(t, contentType, tip.contentType)
	require.Equal(t, from, tip.from)
	require.Equal(t, to, tip.to)
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(tip.detail), &got))
	require.Equal(t, want, got)
}
