package msgtransfer

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/open-im-server/v3/pkg/tools/batcher"
	"github.com/openimsdk/protocol/constant"
	pbconv "github.com/openimsdk/protocol/conversation"
	pbgroup "github.com/openimsdk/protocol/group"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq"
	"github.com/openimsdk/tools/mq/memamq"
)

type gapWebhookCall struct {
	path, key string
	body      map[string]any
}

// newGapMongoHandler returns a handler whose webhook answers are recorded. flush waits for them.
func newGapMongoHandler(t *testing.T, db *fakeTransferDB, after config.AfterConfig) (h *OnlineHistoryMongoConsumerHandler, flush func() []gapWebhookCall) {
	var mu sync.Mutex
	var calls []gapWebhookCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := gapWebhookCall{path: r.URL.Path, key: r.URL.Query().Get(webhook.Key)}
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &call.body)
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, call)
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(srv.Close)
	conf := &Config{}
	conf.WebhooksConfig.AfterMsgSaveDB = after
	h = NewOnlineHistoryMongoConsumerHandler(db, conf)
	queue := memamq.NewMemoryQueue(1, 32)
	h.webhookClient = webhook.NewWebhookClient(srv.URL, queue)
	return h, func() []gapWebhookCall {
		queue.Stop()
		return calls
	}
}

func gapGroupMsg(id string) *sdkws.MsgData {
	return &sdkws.MsgData{SendID: "alice", GroupID: "g1", ClientMsgID: id, SessionType: constant.ReadGroupChatType, ContentType: constant.Text}
}

func TestAfterMsgSaveDBWebhook_CarriesTheStoredMessage(t *testing.T) {
	h, flush := newGapMongoHandler(t, newFakeTransferDB(), config.AfterConfig{Enable: true, Timeout: 3})
	single := &sdkws.MsgData{
		SendID: "alice", RecvID: "bob", ClientMsgID: "c1", ServerMsgID: "s1", SenderPlatformID: 1, SenderNickname: "Alice",
		SenderFaceURL: "face", SessionType: constant.SingleChatType, MsgFrom: 100, ContentType: constant.Text, Content: []byte("hi"),
		Seq: 9, SendTime: 11, CreateTime: 10, Status: 2, AtUserIDList: []string{"bob"}, Ex: "ex",
	}
	notice := &sdkws.MsgData{SendID: "admin", RecvID: "bob", SessionType: constant.NotificationChatType, ContentType: constant.Custom}
	h.HandleChatWs2Mongo(newMQMessage(t, "k", &pbmsg.MsgDataToMongoByMQ{ConversationID: "c", MsgData: []*sdkws.MsgData{single, gapGroupMsg("c2"), notice}}))

	calls := flush()
	require.Len(t, calls, 3)
	require.Equal(t, "/"+callbackstruct.CallbackAfterMsgSaveDBCommand, calls[0].path)
	for field, want := range map[string]any{
		"sendID": "alice", "recvID": "bob", "groupID": "", "clientMsgID": "c1", "serverMsgID": "s1", "senderPlatformID": 1.0,
		"senderNickname": "Alice", "faceURL": "face", "sessionType": 1.0, "msgFrom": 100.0, "contentType": 101.0, "content": "hi",
		"seq": 9.0, "sendTime": 11.0, "createTime": 10.0, "status": 2.0, "atUserList": []any{"bob"}, "ex": "ex",
	} {
		require.Equal(t, want, calls[0].body[field], field)
	}
	key, err := base64.StdEncoding.DecodeString(calls[0].key)
	require.NoError(t, err)
	require.JSONEq(t, `{"sendID":"alice","recvID":"bob","groupID":""}`, string(key))

	require.Equal(t, "g1", calls[1].body["groupID"])
	require.Empty(t, calls[1].body["recvID"])
	require.Equal(t, "bob", calls[2].body["recvID"])
}

func TestAfterMsgSaveDBWebhook_Filter(t *testing.T) {
	typed := func(contentType int32) *sdkws.MsgData {
		m := singleMsg("x", nil)
		m.ContentType = contentType
		return m
	}
	tests := []struct {
		name  string
		after config.AfterConfig
		msg   *sdkws.MsgData
		want  int
	}{
		{"text", config.AfterConfig{Enable: true}, typed(constant.Text), 1},
		{"disabled", config.AfterConfig{}, typed(constant.Text), 0},
		{"typing is never sent", config.AfterConfig{Enable: true}, typed(constant.Typing), 0},
		{"first notification type is never sent", config.AfterConfig{Enable: true}, typed(constant.NotificationBegin), 0},
		{"last notification type is never sent", config.AfterConfig{Enable: true}, typed(constant.NotificationEnd), 0},
		{"just below the notification range", config.AfterConfig{Enable: true}, typed(constant.NotificationBegin - 1), 1},
		{"just above the notification range", config.AfterConfig{Enable: true}, typed(constant.NotificationEnd + 1), 1},
		{"denied type", config.AfterConfig{Enable: true, DeniedTypes: []int32{constant.Picture, constant.Text}}, typed(constant.Text), 0},
		{"other type than the denied one", config.AfterConfig{Enable: true, DeniedTypes: []int32{constant.Picture}}, typed(constant.Text), 1},
		{"attended user", config.AfterConfig{Enable: true, AttentionIds: []string{"bob"}}, typed(constant.Text), 1},
		{"attended group", config.AfterConfig{Enable: true, AttentionIds: []string{"g1"}}, gapGroupMsg("g"), 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, flush := newGapMongoHandler(t, newFakeTransferDB(), tt.after)
			h.webhookAfterMsgSaveDB(context.Background(), &tt.after, tt.msg)
			require.Len(t, flush(), tt.want)
		})
	}
}

func TestGetContent(t *testing.T) {
	require.Equal(t, "hi", GetContent(&sdkws.MsgData{ContentType: constant.Text, Content: []byte("hi")}))
	tips, err := proto.Marshal(&sdkws.TipsComm{JsonDetail: `{"a":1}`})
	require.NoError(t, err)
	require.Equal(t, `{"a":1}`, GetContent(&sdkws.MsgData{ContentType: constant.NotificationBegin, Content: tips}))
	require.Empty(t, GetContent(&sdkws.MsgData{ContentType: constant.NotificationEnd, Content: []byte("broken")}))
}

func TestHandleChatWs2Mongo_UnusableDataIsNotStored(t *testing.T) {
	for name, value := range map[string][]byte{"broken": []byte("broken"), "empty": nil} {
		t.Run(name, func(t *testing.T) {
			db := newFakeTransferDB()
			h, flush := newGapMongoHandler(t, db, config.AfterConfig{Enable: true})
			m := &fakeMQMessage{key: "k", value: value}
			require.NotPanics(t, func() { h.HandleChatWs2Mongo(m) })
			require.Empty(t, db.inserted)
			require.False(t, m.isMarked())
			require.Empty(t, flush())
		})
	}
}

func TestHandleMsg_NotificationSessionCreatesAConversation(t *testing.T) {
	h, conv := newTestHandler(t, newFakeTransferDB())
	m := singleMsg("a", nil)
	m.SessionType = constant.NotificationChatType
	h.handleMsg(context.Background(), "k", "sn_alice_bob", wrap(m), nil)
	require.Len(t, conv.single, 1)
	require.EqualValues(t, constant.NotificationChatType, conv.single[0].ConversationType)
	require.Equal(t, "sn_alice_bob", conv.single[0].ConversationID)
}

func TestHandleMsg_UnknownSessionTypeIsStoredWithoutConversation(t *testing.T) {
	db := newFakeTransferDB()
	h, conv := newTestHandler(t, db)
	m := singleMsg("a", nil)
	m.SessionType = 99
	h.handleMsg(context.Background(), "k", "c", wrap(m), nil)
	require.Empty(t, conv.single)
	require.Empty(t, conv.group)
	require.Equal(t, []string{"cache", "mongo", "push"}, db.steps)
}

type gapBrokenGroup struct{ pbgroup.GroupClient }

func (gapBrokenGroup) GetGroupMemberUserIDs(context.Context, *pbgroup.GetGroupMemberUserIDsReq, ...grpc.CallOption) (*pbgroup.GetGroupMemberUserIDsResp, error) {
	return nil, errors.New("group rpc down")
}

type gapBrokenConversation struct{ pbconv.ConversationClient }

func (gapBrokenConversation) CreateSingleChatConversations(context.Context, *pbconv.CreateSingleChatConversationsReq, ...grpc.CallOption) (*pbconv.CreateSingleChatConversationsResp, error) {
	return nil, errors.New("conversation rpc down")
}

func (gapBrokenConversation) CreateGroupChatConversations(context.Context, *pbconv.CreateGroupChatConversationsReq, ...grpc.CallOption) (*pbconv.CreateGroupChatConversationsResp, error) {
	return nil, errors.New("conversation rpc down")
}

func TestHandleMsg_MessageIsDeliveredEvenIfTheConversationCannotBeCreated(t *testing.T) {
	brokenConv := &rpcli.ConversationClient{ConversationClient: gapBrokenConversation{}}
	for name, tt := range map[string]struct {
		msg   *sdkws.MsgData
		setup func(*OnlineHistoryRedisConsumerHandler)
	}{
		"single chat": {singleMsg("a", nil), func(h *OnlineHistoryRedisConsumerHandler) { h.conversationClient = brokenConv }},
		"group chat":  {gapGroupMsg("a"), func(h *OnlineHistoryRedisConsumerHandler) { h.conversationClient = brokenConv }},
		"group members unavailable": {gapGroupMsg("a"), func(h *OnlineHistoryRedisConsumerHandler) {
			h.groupClient = &rpcli.GroupClient{GroupClient: gapBrokenGroup{}}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			db := newFakeTransferDB()
			h, conv := newTestHandler(t, db)
			tt.setup(h)
			h.handleMsg(context.Background(), "k", "c", wrap(tt.msg), nil)
			require.Equal(t, []string{"cache", "mongo", "push"}, db.steps)
			require.Empty(t, conv.group)
		})
	}
}

// gapFailingDB adds failures the shared fake does not have.
type gapFailingDB struct {
	*fakeTransferDB
	readSeqErr error
	pushErr    error
	pushTried  []string
}

func (f *gapFailingDB) SetHasReadSeqs(context.Context, string, map[string]int64) error {
	return f.readSeqErr
}

func (f *gapFailingDB) SetHasReadSeqToDB(ctx context.Context, conversationID string, seqs map[string]int64) error {
	_ = f.fakeTransferDB.SetHasReadSeqToDB(ctx, conversationID, seqs)
	return f.readSeqErr
}

func (f *gapFailingDB) MsgToPushMQ(ctx context.Context, key, conversationID string, m *sdkws.MsgData) error {
	f.pushTried = append(f.pushTried, m.ClientMsgID+"/"+mcontext.GetOperationID(ctx))
	if f.pushErr != nil {
		return f.pushErr
	}
	return f.fakeTransferDB.MsgToPushMQ(ctx, key, conversationID, m)
}

func TestHandleMsg_ReadSeqFailureDoesNotStopTheMessage(t *testing.T) {
	db := newFakeTransferDB()
	h, _ := newTestHandler(t, db)
	h.msgTransferDatabase = &gapFailingDB{fakeTransferDB: db, readSeqErr: errors.New("redis down")}
	h.handleMsg(context.Background(), "k", "si_alice_bob", wrap(singleMsg("a", nil)), nil)
	require.Equal(t, []string{"cache", "mongo", "push"}, db.steps)
}

func TestToPushTopic_TriesEveryMessageWithItsOwnContext(t *testing.T) {
	db := &gapFailingDB{fakeTransferDB: newFakeTransferDB(), pushErr: errors.New("queue down")}
	h := &OnlineHistoryRedisConsumerHandler{msgTransferDatabase: db}
	msgs := wrap(singleMsg("a", nil), singleMsg("b", nil))
	msgs[0].ctx = mcontext.SetOperationID(context.Background(), "op-a")
	msgs[1].ctx = mcontext.SetOperationID(context.Background(), "op-b")
	h.toPushTopic(context.Background(), "k", "c", msgs)
	require.Equal(t, []string{"a/op-a", "b/op-b"}, db.pushTried)
}

func TestHandleMsg_EmptyListsDoNothing(t *testing.T) {
	db := newFakeTransferDB()
	h, _ := newTestHandler(t, db)
	h.handleMsg(context.Background(), "k", "c", nil, nil)
	h.handleNotification(context.Background(), "k", "n", nil, nil)
	require.Empty(t, db.steps)
}

func gapReceipt(t *testing.T, tips *sdkws.MarkAsReadTips) *sdkws.MsgData {
	t.Helper()
	detail, err := json.Marshal(tips)
	require.NoError(t, err)
	content, err := json.Marshal(&sdkws.NotificationElem{Detail: string(detail)})
	require.NoError(t, err)
	return &sdkws.MsgData{ContentType: constant.HasReadReceipt, Content: content}
}

func TestDoSetReadSeq_SkipsUnusableReceipts(t *testing.T) {
	db := newFakeTransferDB()
	h := &OnlineHistoryRedisConsumerHandler{msgTransferDatabase: db}
	notReceipt := gapReceipt(t, &sdkws.MarkAsReadTips{MarkAsReadUserID: "x", ConversationID: "other", HasReadSeq: 5})
	notReceipt.ContentType = constant.Text
	h.doSetReadSeq(context.Background(), wrap(
		&sdkws.MsgData{ContentType: constant.HasReadReceipt, Content: []byte("broken")},
		&sdkws.MsgData{ContentType: constant.HasReadReceipt, Content: []byte(`{"detail":"broken"}`)},
		gapReceipt(t, &sdkws.MarkAsReadTips{MarkAsReadUserID: "x", HasReadSeq: 5}),
		gapReceipt(t, &sdkws.MarkAsReadTips{MarkAsReadUserID: "x", ConversationID: "negative", HasReadSeq: -1}),
		notReceipt,
		gapReceipt(t, &sdkws.MarkAsReadTips{MarkAsReadUserID: "bob", ConversationID: "c1", HasReadSeq: 5}),
		gapReceipt(t, &sdkws.MarkAsReadTips{MarkAsReadUserID: "bob", ConversationID: "c2", Seqs: []int64{3, 8, 2}}),
	))
	require.Equal(t, map[string]map[string]int64{"c1": {"bob": 5}, "c2": {"bob": 8}}, db.readSeqs)
}

func TestReadSeqs_DatabaseFailureDoesNotStopTheRest(t *testing.T) {
	db := &gapFailingDB{fakeTransferDB: newFakeTransferDB(), readSeqErr: errors.New("mongo down")}
	h, _ := newTestHandler(t, newFakeTransferDB())
	h.msgTransferDatabase = db
	h.doSetReadSeq(context.Background(), wrap(
		gapReceipt(t, &sdkws.MarkAsReadTips{MarkAsReadUserID: "bob", ConversationID: "c1", HasReadSeq: 5}),
		gapReceipt(t, &sdkws.MarkAsReadTips{MarkAsReadUserID: "bob", ConversationID: "c2", HasReadSeq: 6}),
	))
	require.Len(t, db.readSeqs, 2)

	go h.HandleUserHasReadSeqMessages(context.Background())
	h.conversationUserHasReadChan <- &userHasReadSeq{"c3", map[string]int64{"alice": 1}}
	h.conversationUserHasReadChan <- &userHasReadSeq{"c4", map[string]int64{"alice": 2}}
	h.Close() // waits until everything queued is written
	require.Equal(t, map[string]int64{"alice": 2}, db.readSeqs["c4"])
	require.Len(t, db.readSeqs, 4)
}

// gapSameBatch makes the handler wait for exactly n messages, so that they are always in one batch.
func gapSameBatch(h *OnlineHistoryRedisConsumerHandler, n int) {
	old := h.redisMessageBatches
	b := batcher.New[ConsumerMessage](batcher.WithSize(n), batcher.WithWorker(1), batcher.WithInterval(time.Minute), batcher.WithSyncWait(true))
	b.Do, b.Key, b.Sharding, b.OnComplete = old.Do, old.Key, func(string) int { return 0 }, old.OnComplete
	h.redisMessageBatches = b
}

func TestPipeline_SkipsOnlyTheBrokenMessage(t *testing.T) {
	db := newFakeTransferDB()
	h, _ := newTestHandler(t, db)
	gapSameBatch(h, 2)
	runPipeline(t, h, []*fakeMQMessage{
		{key: "alice_bob", value: []byte("broken"), committed: make(chan struct{}, 1)},
		newMQMessage(t, "alice_bob", singleMsg("a", nil)),
	})
	require.Equal(t, []string{"a"}, clientIDs(db.toPush["si_alice_bob"]))
	require.Equal(t, map[string]int64{"alice": 1}, db.readSeqs["si_alice_bob"], "the sender has read the own message")
}

func TestWithAggregationCtx_JoinsOperationIDs(t *testing.T) {
	msgs := wrap(nil, nil, nil)
	msgs[0].ctx = mcontext.SetOperationID(context.Background(), "a")
	msgs[2].ctx = mcontext.SetOperationID(context.Background(), "c")
	require.Equal(t, "a$c", mcontext.GetOperationID(withAggregationCtx(context.Background(), msgs)))
	require.Empty(t, mcontext.GetOperationID(withAggregationCtx(context.Background(), nil)))
}

type gapDiscovery struct {
	fakeDiscovery
	broken string
}

func (d gapDiscovery) GetConn(_ context.Context, name string, _ ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	if name == d.broken {
		return nil, errors.New(name + " is unavailable")
	}
	return nil, nil
}

func TestNewHandler_FailsWhenAServiceIsUnavailable(t *testing.T) {
	conf := &Config{}
	conf.Discovery.RpcService.Group = "group"
	conf.Discovery.RpcService.Conversation = "conversation"
	for _, name := range []string{"group", "conversation"} {
		_, err := NewOnlineHistoryRedisConsumerHandler(context.Background(), gapDiscovery{broken: name}, conf, nil)
		require.ErrorContains(t, err, name+" is unavailable")
	}
}

// gapConsumer blocks until the context ends, or fails at once.
type gapConsumer struct {
	mq.Consumer
	err error
}

func (c gapConsumer) Subscribe(ctx context.Context, _ mq.Handler) error {
	if c.err != nil {
		return c.err
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestStart_EndsWhenAConsumerFailsOrTheServiceStops(t *testing.T) {
	failure := errors.New("queue is gone")
	start := func(ctx context.Context, redis, mongo gapConsumer) error {
		db := newFakeTransferDB()
		h, _ := newTestHandler(t, db)
		m := &MsgTransfer{historyConsumer: redis, historyMongoConsumer: mongo, historyHandler: h, historyMongoHandler: NewOnlineHistoryMongoConsumerHandler(db, &Config{})}
		return m.Start(ctx)
	}
	err := start(context.Background(), gapConsumer{err: failure}, gapConsumer{})
	require.ErrorIs(t, err, failure)
	require.ErrorContains(t, err, "history consumer")
	err = start(context.Background(), gapConsumer{}, gapConsumer{err: failure})
	require.ErrorIs(t, err, failure)
	require.ErrorContains(t, err, "history mongo consumer")

	stop := errors.New("service stops")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(stop)
	require.ErrorIs(t, start(ctx, gapConsumer{}, gapConsumer{}), stop)
}

// KNOWN ISSUE, current behavior.
// attentionIds limits the webhook to some users and groups. The code compares the content type with
// the session types, so the limit never applies and messages of everybody are sent out.
func TestKnownIssue_AttentionIdsAreIgnored(t *testing.T) {
	after := config.AfterConfig{Enable: true, AttentionIds: []string{"someone-else"}}
	h, flush := newGapMongoHandler(t, newFakeTransferDB(), after)
	h.webhookAfterMsgSaveDB(context.Background(), &after, singleMsg("a", nil))
	h.webhookAfterMsgSaveDB(context.Background(), &after, gapGroupMsg("b"))
	require.Len(t, flush(), 2)
}

// KNOWN ISSUE, current behavior.
// callbackAfterMsgSaveDBCommand says that the message was saved. It is also sent when saving failed.
func TestKnownIssue_SavedWebhookIsSentWhenSavingFailed(t *testing.T) {
	db := newFakeTransferDB()
	db.insertErr = errors.New("mongo down")
	h, flush := newGapMongoHandler(t, db, config.AfterConfig{Enable: true, Timeout: 3})
	h.HandleChatWs2Mongo(newMQMessage(t, "k", &pbmsg.MsgDataToMongoByMQ{ConversationID: "c", MsgData: []*sdkws.MsgData{singleMsg("a", nil)}}))
	require.Empty(t, db.inserted)
	require.Len(t, flush(), 1)
}

// KNOWN ISSUE, current behavior.
// A single chat and a notification chat between the same two users share the queue key, so they can
// be in one batch. Each message must go to its own conversation (si_ and sn_). The first message
// decides for the whole batch, and the others are stored in the wrong conversation.
func TestKnownIssue_SessionTypesOfTheSamePairAreMixedUp(t *testing.T) {
	db := newFakeTransferDB()
	h, _ := newTestHandler(t, db)
	notice := singleMsg("notice", nil)
	notice.SessionType = constant.NotificationChatType
	gapSameBatch(h, 2)
	runPipeline(t, h, []*fakeMQMessage{
		newMQMessage(t, "alice_bob", singleMsg("chat", nil)),
		newMQMessage(t, "alice_bob", notice),
	})
	require.Equal(t, []string{"chat", "notice"}, clientIDs(db.toMongo["si_alice_bob"]))
	require.Empty(t, db.toMongo["sn_alice_bob"])
}
