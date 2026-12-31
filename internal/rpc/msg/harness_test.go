package msg

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/rpccache"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	pbconv "github.com/openimsdk/protocol/conversation"
	pbgroup "github.com/openimsdk/protocol/group"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq/memamq"
)

// The harness runs msgServer with the real message database code, local caches, notification sender and webhook client.
// Only the edges are fake: storage, queue, lock and the other RPC services. The fake services make the same permission
// checks as the real ones, so a call with the wrong identity fails here too.
//
// World: alice and bob have a single chat. Group g1 has owner olga, admins adam and anna, members alice and bob.
// carol exists but shares nothing with them. imAdmin is the system administrator.

const (
	mtSingle = "si_alice_bob"
	mtGroup  = "sg_g1"
	mtNow    = int64(1700000000000)
)

type mtHarness struct {
	t      *testing.T
	s      *msgServer
	world  *mtWorld
	store  *mtStore
	stream *mtStream
	lock   *mtLock
	notif  *memamq.MemoryQueue
	hooks  *memamq.MemoryQueue
}

func newMT(t *testing.T) *mtHarness {
	t.Helper()
	fail := &mtFail{errs: map[string]error{}}
	h := &mtHarness{
		t:     t,
		world: newMTWorld(fail),
		store: &mtStore{
			mtFail: fail, docs: map[string]map[int64]*model.MsgInfoModel{}, convMax: map[string]int64{}, convMin: map[string]int64{},
			convTime: map[string]int64{}, userMax: map[string]int64{}, userMin: map[string]int64{}, userRead: map[string]int64{}, status: map[string]int32{},
		},
		stream: &mtStream{mtFail: fail, msgs: map[string]*cache.StreamMsg{}},
		lock:   &mtLock{mtFail: fail},
		notif:  memamq.NewMemoryQueue(1, 64), // one worker keeps the order and makes flush reliable
		hooks:  memamq.NewMemoryQueue(1, 64),
	}
	t.Cleanup(h.notif.Stop)
	t.Cleanup(h.hooks.Stop)
	noCache := &config.LocalCache{}
	conv := &rpcli.ConversationClient{ConversationClient: mtConvRPC{w: h.world}}
	h.s = &msgServer{
		MsgDatabase:            controller.NewCommonMsgDatabase(h.store, h.store, h.store, h.store, mtProducer{h.store}),
		StreamMsgDatabase:      h.stream,
		UserLocalCache:         rpccache.NewUserLocalCache(&rpcli.UserClient{UserClient: mtUserRPC{w: h.world}}, noCache, nil),
		FriendLocalCache:       rpccache.NewFriendLocalCache(&rpcli.RelationClient{FriendClient: mtFriendRPC{w: h.world}}, noCache, nil),
		GroupLocalCache:        rpccache.NewGroupLocalCache(&rpcli.GroupClient{GroupClient: mtGroupRPC{w: h.world}}, noCache, nil),
		ConversationLocalCache: rpccache.NewConversationLocalCache(conv, noCache, nil),
		conversationClient:     conv,
		groupClient:            &rpcli.GroupClient{GroupClient: mtGroupRPC{w: h.world}},
		config:                 &Config{},
		adminUserIDs:           []string{"imAdmin"},
		lock:                   h.lock,
		webhookClient:          webhook.NewWebhookClient("http://127.0.0.1:1", h.hooks),
	}
	h.s.config.Share.IMAdminUser.UserIDs = h.s.adminUserIDs
	// Same wiring as in Start.
	h.s.notificationSender = notification.NewNotificationSender(&config.Notification{}, notification.WithLocalSendMsg(h.s.SendMsg), notification.WithQueue(h.notif))
	h.s.msgNotificationSender = NewMsgNotificationSender(h.s.config, notification.WithLocalSendMsg(h.s.SendMsg), notification.WithQueue(h.notif))
	return h
}

// ctx is the context of a request sent by userID.
func (h *mtHarness) ctx(userID string) context.Context {
	return authverify.WithIMAdminUserIDs(mcontext.SetOperationID(as(userID), "op-1"), []string{"imAdmin"})
}

func (h *mtHarness) failWith(op string) error {
	err := errors500(op)
	h.store.set(op, err)
	return err
}

func errors500(op string) error { return errs.ErrInternalServer.WrapMsg(op + " failed") }

// flush waits until all notifications and async webhooks pushed so far are done.
func (h *mtHarness) flush() {
	h.t.Helper()
	for _, q := range []*memamq.MemoryQueue{h.notif, h.hooks} {
		done := make(chan struct{})
		require.NoError(h.t, q.Push(func() { close(done) }))
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			h.t.Fatal("queue did not drain")
		}
	}
}

// notifications returns what was queued with the content type, after all pending notifications were sent.
func (h *mtHarness) notifications(contentType int32) []*sdkws.MsgData {
	h.t.Helper()
	h.flush()
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	var res []*sdkws.MsgData
	for _, q := range h.store.queued {
		if q.msg.ContentType == contentType {
			res = append(res, q.msg)
		}
	}
	return res
}

func mtTips[T any](t *testing.T, m *sdkws.MsgData) *T {
	t.Helper()
	var elem sdkws.NotificationElem
	require.NoError(t, json.Unmarshal(m.Content, &elem))
	tips := new(T)
	require.NoError(t, json.Unmarshal([]byte(elem.Detail), tips))
	return tips
}

// put stores messages with the seqs 1, 2, 3... after the ones already there.
func (h *mtHarness) put(conversationID string, msgs ...*model.MsgDataModel) {
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	for _, m := range msgs {
		h.store.convMax[conversationID]++
		m.Seq = h.store.convMax[conversationID]
		if m.ClientMsgID == "" {
			m.ClientMsgID = fmt.Sprintf("client-%d", m.Seq)
		}
		if m.SendTime == 0 {
			m.SendTime = mtNow + m.Seq
		}
		h.store.slot(conversationID, m.Seq).Msg = m
	}
}

func (h *mtHarness) stored(conversationID string, seq int64) *model.MsgInfoModel {
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	if m := h.store.docs[conversationID][seq]; m != nil {
		return mtClone(m) // background work may still change the original
	}
	return nil
}

func mtSingleMsg(sendID, recvID, text string) *model.MsgDataModel {
	return &model.MsgDataModel{SendID: sendID, RecvID: recvID, SessionType: constant.SingleChatType, ContentType: constant.Text, Content: text}
}

func mtGroupMsg(sendID, text string) *model.MsgDataModel {
	return &model.MsgDataModel{SendID: sendID, GroupID: "g1", SessionType: constant.ReadGroupChatType, ContentType: constant.Text, Content: text}
}

// mtFail lets a test make one operation fail.
type mtFail struct {
	failMu sync.Mutex
	errs   map[string]error
}

func (f *mtFail) set(op string, err error) {
	f.failMu.Lock()
	defer f.failMu.Unlock()
	f.errs[op] = err
}

func (f *mtFail) check(op string) error {
	f.failMu.Lock()
	defer f.failMu.Unlock()
	return f.errs[op]
}

// mtStore keeps messages and seqs in memory. It stands below controller.CommonMsgDatabase.
type mtStore struct {
	database.Msg
	cache.MsgCache
	cache.SeqUser
	cache.SeqConversationCache
	*mtFail

	mu       sync.Mutex
	docs     map[string]map[int64]*model.MsgInfoModel
	convMax  map[string]int64
	convMin  map[string]int64
	convTime map[string]int64
	userMax  map[string]int64 // conversation|user
	userMin  map[string]int64
	userRead map[string]int64
	status   map[string]int32
	queued   []queuedMsg
	writes   []string // every change, in order

	search       []*model.MsgInfoModel
	userCounts   []*model.UserCount
	groupCounts  []*model.GroupCount
	rangeStart   time.Time
	rangeEnd     time.Time
	rangeArgs    []any
	expired      []*model.MsgDocModel
	expireBefore int64
	expireLimit  int
}

type mtProducer struct{ s *mtStore }

func (p mtProducer) SendMessage(_ context.Context, key string, value []byte) error {
	if err := p.s.check("SendMessage"); err != nil {
		return err
	}
	var m sdkws.MsgData
	if err := proto.Unmarshal(value, &m); err != nil {
		return err
	}
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	p.s.queued = append(p.s.queued, queuedMsg{key: key, msg: &m})
	return nil
}

func (p mtProducer) Close() error { return nil }

func mtKey(conversationID, userID string) string { return conversationID + "|" + userID }

func (s *mtStore) slot(conversationID string, seq int64) *model.MsgInfoModel {
	if s.docs[conversationID] == nil {
		s.docs[conversationID] = map[int64]*model.MsgInfoModel{}
	}
	if s.docs[conversationID][seq] == nil {
		s.docs[conversationID][seq] = &model.MsgInfoModel{}
	}
	return s.docs[conversationID][seq]
}

func (s *mtStore) slotByDoc(docID string, index int64) (*model.MsgInfoModel, string) {
	i := strings.LastIndex(docID, ":")
	doc, _ := strconv.ParseInt(docID[i+1:], 10, 64)
	seq := doc*(*model.MsgDocModel)(nil).GetSingleGocMsgNum() + index + 1
	return s.slot(docID[:i], seq), fmt.Sprintf("%s/%d", docID[:i], seq)
}

// write runs fn under the lock and records it, unless the operation is told to fail.
func (s *mtStore) write(op, detail string, fn func()) error {
	if err := s.check(op); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
	s.writes = append(s.writes, op+" "+detail)
	return nil
}

func (s *mtStore) written() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.writes...)
}

func (s *mtStore) queuedMsgs() []queuedMsg {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]queuedMsg(nil), s.queued...)
}

func (s *mtStore) UpdateMsg(_ context.Context, docID string, index int64, key string, value any) (*mongo.UpdateResult, error) {
	err := s.write("UpdateMsg", key+" "+docID+" "+strconv.FormatInt(index, 10), func() {
		slot, _ := s.slotByDoc(docID, index)
		switch v := value.(type) {
		case *model.MsgDataModel:
			c := *v
			slot.Msg = &c
		case *model.RevokeModel:
			c := *v
			slot.Revoke = &c
		}
	})
	return &mongo.UpdateResult{MatchedCount: 1}, err
}

func (s *mtStore) PushUnique(_ context.Context, docID string, index int64, _ string, value any) (*mongo.UpdateResult, error) {
	s.mu.Lock()
	slot, name := s.slotByDoc(docID, index)
	s.mu.Unlock()
	err := s.write("DeleteForUser", name, func() { slot.DelList = append(slot.DelList, value.([]string)...) })
	return &mongo.UpdateResult{MatchedCount: 1}, err
}

func (s *mtStore) DeleteMsgsInOneDocByIndex(_ context.Context, docID string, indexes []int) error {
	for _, index := range indexes {
		s.mu.Lock()
		slot, name := s.slotByDoc(docID, int64(index))
		s.mu.Unlock()
		if err := s.write("DeleteForAll", name, func() { *slot = model.MsgInfoModel{} }); err != nil {
			return err
		}
	}
	return nil
}

func (s *mtStore) MarkSingleChatMsgsAsRead(_ context.Context, userID string, docID string, indexes []int64) error {
	return s.write("MarkRead", fmt.Sprint(docID, " ", len(indexes)), func() {
		for _, index := range indexes {
			if slot, _ := s.slotByDoc(docID, index); slot.Msg != nil && slot.Msg.SendID != userID {
				slot.IsRead = true
			}
		}
	})
}

func (s *mtStore) DeleteDoc(_ context.Context, docID string) error {
	return s.write("DeleteDoc", docID, func() {})
}

func (s *mtStore) GetRandBeforeMsg(_ context.Context, ts int64, limit int) ([]*model.MsgDocModel, error) {
	if err := s.check("GetRandBeforeMsg"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireBefore, s.expireLimit = ts, limit
	var res []*model.MsgDocModel
	for _, doc := range s.expired {
		old := true
		for _, m := range doc.Msg {
			old = old && (m.Msg == nil || m.Msg.SendTime <= ts)
		}
		if old && len(res) < limit {
			res = append(res, doc)
		}
	}
	return res, nil
}

func (s *mtStore) GetLastMessageSeqByTime(_ context.Context, conversationID string, t int64) (int64, error) {
	if err := s.check("GetLastMessageSeqByTime"); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var res int64
	for seq, m := range s.docs[conversationID] {
		if m.Msg != nil && m.Msg.SendTime <= t && seq > res {
			res = seq
		}
	}
	return res, nil
}

func (s *mtStore) GetLastMessage(_ context.Context, conversationID string) (*model.MsgInfoModel, error) {
	if err := s.check("GetLastMessage"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for seq := s.convMax[conversationID]; seq > 0; seq-- {
		if m := s.docs[conversationID][seq]; m != nil && m.Msg != nil {
			return mtClone(m), nil
		}
	}
	return nil, errs.Wrap(mongo.ErrNoDocuments)
}

func (s *mtStore) FindOneByDocID(_ context.Context, docID string) (*model.MsgDocModel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := strings.LastIndex(docID, ":")
	if len(s.docs[docID[:i]]) == 0 {
		return nil, errs.Wrap(mongo.ErrNoDocuments)
	}
	doc := &model.MsgDocModel{DocID: docID, Msg: make([]*model.MsgInfoModel, 100)}
	for index := range doc.Msg {
		slot, _ := s.slotByDoc(docID, int64(index))
		doc.Msg[index] = slot
	}
	return doc, nil
}

func (s *mtStore) SearchMessage(context.Context, *pbmsg.SearchMessageReq) (int64, []*model.MsgInfoModel, error) {
	return int64(len(s.search)) + 10, s.search, s.check("SearchMessage")
}

func (s *mtStore) RangeUserSendCount(_ context.Context, start, end time.Time, group, ase bool, page, show int32) (int64, int64, []*model.UserCount, map[string]int64, error) {
	s.rangeStart, s.rangeEnd, s.rangeArgs = start, end, []any{group, ase, page, show}
	return 30, 3, s.userCounts, map[string]int64{"2026-01-01": 30}, s.check("RangeUserSendCount")
}

func (s *mtStore) RangeGroupSendCount(_ context.Context, start, end time.Time, ase bool, page, show int32) (int64, int64, []*model.GroupCount, map[string]int64, error) {
	s.rangeStart, s.rangeEnd, s.rangeArgs = start, end, []any{ase, page, show}
	return 40, 4, s.groupCounts, map[string]int64{"2026-01-01": 40}, s.check("RangeGroupSendCount")
}

func mtClone(m *model.MsgInfoModel) *model.MsgInfoModel {
	c := *m
	if m.Msg != nil {
		data := *m.Msg
		c.Msg = &data
	}
	c.DelList = append([]string(nil), m.DelList...)
	return &c
}

func (s *mtStore) GetMessageBySeqs(_ context.Context, conversationID string, seqs []int64) ([]*model.MsgInfoModel, error) {
	if err := s.check("GetMessageBySeqs"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var res []*model.MsgInfoModel
	for _, seq := range seqs {
		if m := s.docs[conversationID][seq]; m != nil && m.Msg != nil {
			res = append(res, mtClone(m))
		}
	}
	return res, nil
}

func (s *mtStore) DelMessageBySeqs(_ context.Context, conversationID string, seqs []int64) error {
	return s.write("DropCache", fmt.Sprint(conversationID, " ", len(seqs)), func() {})
}

func (s *mtStore) GetMessageSeq(_ context.Context, conversationID string, clientMsgID string) (int64, error) {
	if err := s.check("GetMessageSeq"); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for seq, m := range s.docs[conversationID] {
		if m.Msg != nil && m.Msg.ClientMsgID == clientMsgID {
			return seq, nil
		}
	}
	return 0, redis.Nil
}

func (s *mtStore) SetSendMsgStatus(_ context.Context, id string, status int32) error {
	return s.write("SetSendMsgStatus", id, func() { s.status[id] = status })
}

func (s *mtStore) GetSendMsgStatus(_ context.Context, id string) (int32, error) {
	if err := s.check("GetSendMsgStatus"); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.status[id]; ok {
		return v, nil
	}
	return 0, errs.Wrap(redis.Nil)
}

func (s *mtStore) get(op string, m map[string]int64, key string) (int64, error) {
	if err := s.check(op); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return m[key], nil
}

func (s *mtStore) GetMaxSeq(_ context.Context, id string) (int64, error) {
	return s.get("GetMaxSeq", s.convMax, id)
}
func (s *mtStore) GetMinSeq(_ context.Context, id string) (int64, error) {
	return s.get("GetMinSeq", s.convMin, id)
}
func (s *mtStore) GetUserMaxSeq(_ context.Context, id, userID string) (int64, error) {
	return s.get("GetUserMaxSeq", s.userMax, mtKey(id, userID))
}
func (s *mtStore) GetUserMinSeq(_ context.Context, id, userID string) (int64, error) {
	return s.get("GetUserMinSeq", s.userMin, mtKey(id, userID))
}
func (s *mtStore) GetUserReadSeq(_ context.Context, id, userID string) (int64, error) {
	return s.get("GetUserReadSeq", s.userRead, mtKey(id, userID))
}

func (s *mtStore) GetMaxSeqs(_ context.Context, ids []string) (map[string]int64, error) {
	if err := s.check("GetMaxSeqs"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	res := map[string]int64{}
	for _, id := range ids {
		res[id] = s.convMax[id]
	}
	return res, nil
}

func (s *mtStore) GetMaxSeqsWithTime(_ context.Context, ids []string) (map[string]database.SeqTime, error) {
	if err := s.check("GetMaxSeqsWithTime"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	res := map[string]database.SeqTime{}
	for _, id := range ids {
		res[id] = database.SeqTime{Seq: s.convMax[id], Time: s.convTime[id]}
	}
	return res, nil
}

// GetCacheMaxSeqWithTime only knows conversations with a time, like the real cache which never loads missing keys.
func (s *mtStore) GetCacheMaxSeqWithTime(_ context.Context, ids []string) (map[string]database.SeqTime, error) {
	if err := s.check("GetCacheMaxSeqWithTime"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	res := map[string]database.SeqTime{}
	for _, id := range ids {
		if t, ok := s.convTime[id]; ok {
			res[id] = database.SeqTime{Seq: s.convMax[id], Time: t}
		}
	}
	return res, nil
}

func (s *mtStore) SetMinSeq(_ context.Context, id string, seq int64) error {
	return s.write("SetMinSeq", fmt.Sprint(id, " ", seq), func() { s.convMin[id] = seq })
}

func (s *mtStore) SetMinSeqs(_ context.Context, seqs map[string]int64) error {
	return s.write("SetMinSeqs", fmt.Sprint(seqs), func() {
		for id, seq := range seqs {
			s.convMin[id] = seq
		}
	})
}

func (s *mtStore) SetUserMinSeqs(_ context.Context, userID string, seqs map[string]int64) error {
	return s.write("SetUserMinSeqs", userID+" "+fmt.Sprint(seqs), func() {
		for id, seq := range seqs {
			s.userMin[mtKey(id, userID)] = seq
		}
	})
}

func (s *mtStore) SetUserMinSeq(_ context.Context, id, userID string, seq int64) error {
	return s.write("SetUserMinSeq", fmt.Sprint(id, " ", userID, " ", seq), func() { s.userMin[mtKey(id, userID)] = seq })
}

func (s *mtStore) SetUserMaxSeq(_ context.Context, id, userID string, seq int64) error {
	return s.write("SetUserMaxSeq", fmt.Sprint(id, " ", userID, " ", seq), func() { s.userMax[mtKey(id, userID)] = seq })
}

// SetUserReadSeq never goes back, like the Redis implementation.
func (s *mtStore) SetUserReadSeq(_ context.Context, id, userID string, seq int64) error {
	return s.write("SetUserReadSeq", fmt.Sprint(id, " ", userID, " ", seq), func() {
		if k := mtKey(id, userID); s.userRead[k] < seq {
			s.userRead[k] = seq
		}
	})
}

func (s *mtStore) SetUserReadSeqs(_ context.Context, userID string, seqs map[string]int64) error {
	return s.write("SetUserReadSeqs", userID+" "+fmt.Sprint(seqs), func() {
		for id, seq := range seqs {
			s.userRead[mtKey(id, userID)] = seq
		}
	})
}

func (s *mtStore) GetUserReadSeqs(_ context.Context, userID string, ids []string) (map[string]int64, error) {
	if err := s.check("GetUserReadSeqs"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	res := map[string]int64{}
	for _, id := range ids {
		if v, ok := s.userRead[mtKey(id, userID)]; ok {
			res[id] = v
		}
	}
	return res, nil
}

func (s *mtStore) readSeq(id, userID string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.userRead[mtKey(id, userID)]
}

type mtLock struct {
	*mtFail
	mu       sync.Mutex
	locked   []string
	unlocked []string
	failOnce error
}

func (l *mtLock) Lock(_ context.Context, key string, _ time.Duration) (string, error) {
	if err := l.check("Lock"); err != nil {
		return "", err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.failOnce; err != nil {
		l.failOnce = nil
		return "", err
	}
	l.locked = append(l.locked, key)
	return "token-" + key, nil
}

func (l *mtLock) Unlock(_ context.Context, key, value string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if value == "token-"+key {
		l.unlocked = append(l.unlocked, key)
	}
}

// mtStream follows pkg/common/storage/cache/redis/stream_msg.go.
type mtStream struct {
	*mtFail
	mu   sync.Mutex
	msgs map[string]*cache.StreamMsg
}

func (x *mtStream) CreateStreamMsg(_ context.Context, conversationID, clientMsgID string, m *cache.StreamMsg) error {
	if err := x.check("CreateStreamMsg"); err != nil {
		return err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	c := *m
	c.Packets, c.End = map[int64]string{}, false
	if old := x.msgs[mtKey(conversationID, clientMsgID)]; old != nil {
		c.Packets = old.Packets // HSet only replaces the fixed fields
	}
	x.msgs[mtKey(conversationID, clientMsgID)] = &c
	return nil
}

func (x *mtStream) AppendStreamMsg(_ context.Context, conversationID, clientMsgID string, startIndex int, packets []string, end bool, _ bool) (*cache.StreamMsg, error) {
	if err := x.check("AppendStreamMsg"); err != nil {
		return nil, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	m := x.msgs[mtKey(conversationID, clientMsgID)]
	if m == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("stream message not found")
	}
	for i, p := range packets {
		m.Packets[int64(startIndex+i)] = p
	}
	m.End, m.UpdateTime = end, time.Now().UnixMilli()
	return x.clone(m), nil
}

func (x *mtStream) clone(m *cache.StreamMsg) *cache.StreamMsg {
	c := *m
	c.Packets = make(map[int64]string, len(m.Packets))
	for k, v := range m.Packets {
		c.Packets[k] = v
	}
	return &c
}

func (x *mtStream) GetStreamMsg(_ context.Context, conversationID, clientMsgID string) (*cache.StreamMsg, error) {
	if err := x.check("GetStreamMsg"); err != nil {
		return nil, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if m := x.msgs[mtKey(conversationID, clientMsgID)]; m != nil {
		return x.clone(m), nil
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("stream message not found")
}

func (x *mtStream) GetStreamMsgEnd(_ context.Context, conversationID, clientMsgID string) (bool, error) {
	if err := x.check("GetStreamMsgEnd"); err != nil {
		return false, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if m := x.msgs[mtKey(conversationID, clientMsgID)]; m != nil {
		return m.End, nil
	}
	return false, redis.Nil
}

// mtWorld is the data behind the user, relation, group and conversation services.
type mtWorld struct {
	*mtFail
	mu        sync.Mutex
	users     map[string]*sdkws.UserInfo
	globalOpt map[string]int32
	blacks    map[string]string // owner -> blocked user
	friends   map[string]string // owner -> friend
	groups    map[string]*sdkws.GroupInfo
	members   map[string]map[string]*sdkws.GroupMemberFullInfo
	convs     map[string]map[string]*pbconv.Conversation // user -> conversation ID
	pinned    map[string][]string

	atOpen   bool // skip the permission check of SetConversations
	atCalls  []*pbconv.SetConversationsReq
	atSignal chan struct{} // receives one value per SetConversations call, if set
	minSeqs  []*pbconv.SetConversationMinSeqReq
}

func newMTWorld(fail *mtFail) *mtWorld {
	w := &mtWorld{
		mtFail: fail, users: map[string]*sdkws.UserInfo{}, globalOpt: map[string]int32{}, blacks: map[string]string{}, friends: map[string]string{},
		groups:  map[string]*sdkws.GroupInfo{"g1": {GroupID: "g1", GroupName: "Group One", OwnerUserID: "olga", FaceURL: "g1.png", GroupType: constant.WorkingGroup}},
		members: map[string]map[string]*sdkws.GroupMemberFullInfo{"g1": {}}, convs: map[string]map[string]*pbconv.Conversation{}, pinned: map[string][]string{},
	}
	for _, id := range []string{"alice", "bob", "carol", "olga", "adam", "anna", "imAdmin"} {
		w.users[id] = &sdkws.UserInfo{UserID: id, Nickname: "Nick " + id, FaceURL: id + ".png", AppMangerLevel: constant.AppOrdinaryUsers}
	}
	for id, role := range map[string]int32{"olga": constant.GroupOwner, "adam": constant.GroupAdmin, "anna": constant.GroupAdmin, "alice": constant.GroupOrdinaryUsers, "bob": constant.GroupOrdinaryUsers} {
		w.members["g1"][id] = &sdkws.GroupMemberFullInfo{GroupID: "g1", UserID: id, RoleLevel: role}
		w.addConv(id, &pbconv.Conversation{ConversationID: mtGroup, ConversationType: constant.ReadGroupChatType, GroupID: "g1"})
	}
	w.addConv("alice", &pbconv.Conversation{ConversationID: mtSingle, ConversationType: constant.SingleChatType, UserID: "bob"})
	w.addConv("bob", &pbconv.Conversation{ConversationID: mtSingle, ConversationType: constant.SingleChatType, UserID: "alice"})
	return w
}

func (w *mtWorld) addConv(owner string, c *pbconv.Conversation) {
	if w.convs[owner] == nil {
		w.convs[owner] = map[string]*pbconv.Conversation{}
	}
	c.OwnerUserID = owner
	w.convs[owner][c.ConversationID] = c
}

type mtUserRPC struct {
	pbuser.UserClient
	w *mtWorld
}

func (f mtUserRPC) GetDesignateUsers(_ context.Context, in *pbuser.GetDesignateUsersReq, _ ...grpc.CallOption) (*pbuser.GetDesignateUsersResp, error) {
	if err := f.w.check("GetDesignateUsers"); err != nil {
		return nil, err
	}
	resp := &pbuser.GetDesignateUsersResp{}
	for _, id := range in.UserIDs {
		if u := f.w.users[id]; u != nil {
			resp.UsersInfo = append(resp.UsersInfo, u)
		}
	}
	return resp, nil
}

func (f mtUserRPC) GetGlobalRecvMessageOpt(ctx context.Context, in *pbuser.GetGlobalRecvMessageOptReq, _ ...grpc.CallOption) (*pbuser.GetGlobalRecvMessageOptResp, error) {
	if err := f.w.check("GetGlobalRecvMessageOpt"); err != nil {
		return nil, err
	}
	return &pbuser.GetGlobalRecvMessageOptResp{GlobalRecvMsgOpt: f.w.globalOpt[in.UserID]}, nil
}

type mtFriendRPC struct {
	relation.FriendClient
	w *mtWorld
}

func (f mtFriendRPC) IsBlack(ctx context.Context, in *relation.IsBlackReq, _ ...grpc.CallOption) (*relation.IsBlackResp, error) {
	if err := f.w.check("IsBlack"); err != nil {
		return nil, err
	}
	if err := authverify.CheckAccessIn(ctx, in.UserID1, in.UserID2); err != nil {
		return nil, err
	}
	return &relation.IsBlackResp{InUser1Blacks: f.w.blacks[in.UserID1] == in.UserID2, InUser2Blacks: f.w.blacks[in.UserID2] == in.UserID1}, nil
}

func (f mtFriendRPC) IsFriend(ctx context.Context, in *relation.IsFriendReq, _ ...grpc.CallOption) (*relation.IsFriendResp, error) {
	if err := f.w.check("IsFriend"); err != nil {
		return nil, err
	}
	if err := authverify.CheckAccessIn(ctx, in.UserID1, in.UserID2); err != nil {
		return nil, err
	}
	return &relation.IsFriendResp{InUser1Friends: f.w.friends[in.UserID1] == in.UserID2, InUser2Friends: f.w.friends[in.UserID2] == in.UserID1}, nil
}

type mtGroupRPC struct {
	pbgroup.GroupClient
	w *mtWorld
}

func (f mtGroupRPC) GetGroupInfoCache(_ context.Context, in *pbgroup.GetGroupInfoCacheReq, _ ...grpc.CallOption) (*pbgroup.GetGroupInfoCacheResp, error) {
	if err := f.w.check("GetGroupInfoCache"); err != nil {
		return nil, err
	}
	g := f.w.groups[in.GroupID]
	if g == nil {
		return nil, errs.ErrRecordNotFound.Wrap()
	}
	g = proto.Clone(g).(*sdkws.GroupInfo)
	g.OwnerUserID, g.MemberCount = "", 0 // the group service leaves them empty here
	return &pbgroup.GetGroupInfoCacheResp{GroupInfo: g}, nil
}

// GetGroupsInfo leaves out groups which do not exist.
func (f mtGroupRPC) GetGroupsInfo(_ context.Context, in *pbgroup.GetGroupsInfoReq, _ ...grpc.CallOption) (*pbgroup.GetGroupsInfoResp, error) {
	if err := f.w.check("GetGroupsInfo"); err != nil {
		return nil, err
	}
	resp := &pbgroup.GetGroupsInfoResp{}
	for _, id := range in.GroupIDs {
		if g := f.w.groups[id]; g != nil {
			g = proto.Clone(g).(*sdkws.GroupInfo)
			g.MemberCount = uint32(len(f.w.members[id]))
			resp.GroupInfos = append(resp.GroupInfos, g)
		}
	}
	return resp, nil
}

func (f mtGroupRPC) GetGroupMemberUserIDs(ctx context.Context, in *pbgroup.GetGroupMemberUserIDsReq, _ ...grpc.CallOption) (*pbgroup.GetGroupMemberUserIDsResp, error) {
	if err := f.w.check("GetGroupMemberUserIDs"); err != nil {
		return nil, err
	}
	resp := &pbgroup.GetGroupMemberUserIDsResp{}
	for id := range f.w.members[in.GroupID] {
		resp.UserIDs = append(resp.UserIDs, id)
	}
	if !f.w.atOpen {
		if err := authverify.CheckAccessIn(ctx, resp.UserIDs...); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

func (f mtGroupRPC) GetGroupMemberCache(ctx context.Context, in *pbgroup.GetGroupMemberCacheReq, _ ...grpc.CallOption) (*pbgroup.GetGroupMemberCacheResp, error) {
	if err := f.w.check("GetGroupMemberCache"); err != nil {
		return nil, err
	}
	if !authverify.IsAdmin(ctx) && f.w.members[in.GroupID][mcontext.GetOpUserID(ctx)] == nil {
		return nil, errs.ErrNoPermission.WrapMsg("op user not in group")
	}
	m := f.w.members[in.GroupID][in.GroupMemberID]
	if m == nil {
		return nil, errs.ErrRecordNotFound.Wrap()
	}
	return &pbgroup.GetGroupMemberCacheResp{Member: m}, nil
}

type mtConvRPC struct {
	pbconv.ConversationClient
	w *mtWorld
}

func (f mtConvRPC) GetConversation(ctx context.Context, in *pbconv.GetConversationReq, _ ...grpc.CallOption) (*pbconv.GetConversationResp, error) {
	if err := f.w.check("GetConversation"); err != nil {
		return nil, err
	}
	if err := authverify.CheckAccess(ctx, in.OwnerUserID); err != nil {
		return nil, err
	}
	c := f.w.convs[in.OwnerUserID][in.ConversationID]
	if c == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("conversation not found")
	}
	return &pbconv.GetConversationResp{Conversation: c}, nil
}

func (f mtConvRPC) GetConversations(ctx context.Context, in *pbconv.GetConversationsReq, _ ...grpc.CallOption) (*pbconv.GetConversationsResp, error) {
	if err := f.w.check("GetConversations"); err != nil {
		return nil, err
	}
	if err := authverify.CheckAccess(ctx, in.OwnerUserID); err != nil {
		return nil, err
	}
	resp := &pbconv.GetConversationsResp{}
	for _, id := range in.ConversationIDs {
		if c := f.w.convs[in.OwnerUserID][id]; c != nil {
			resp.Conversations = append(resp.Conversations, c)
		}
	}
	return resp, nil
}

func (f mtConvRPC) GetConversationIDs(ctx context.Context, in *pbconv.GetConversationIDsReq, _ ...grpc.CallOption) (*pbconv.GetConversationIDsResp, error) {
	if err := f.w.check("GetConversationIDs"); err != nil {
		return nil, err
	}
	if err := authverify.CheckAccess(ctx, in.UserID); err != nil {
		return nil, err
	}
	resp := &pbconv.GetConversationIDsResp{}
	for id := range f.w.convs[in.UserID] {
		resp.ConversationIDs = append(resp.ConversationIDs, id)
	}
	return resp, nil
}

func (f mtConvRPC) GetPinnedConversationIDs(_ context.Context, in *pbconv.GetPinnedConversationIDsReq, _ ...grpc.CallOption) (*pbconv.GetPinnedConversationIDsResp, error) {
	if err := f.w.check("GetPinnedConversationIDs"); err != nil {
		return nil, err
	}
	return &pbconv.GetPinnedConversationIDsResp{ConversationIDs: f.w.pinned[in.UserID]}, nil
}

func (f mtConvRPC) SetConversations(ctx context.Context, in *pbconv.SetConversationsReq, _ ...grpc.CallOption) (*pbconv.SetConversationsResp, error) {
	if f.w.atSignal != nil {
		defer func() { f.w.atSignal <- struct{}{} }()
	}
	if !f.w.atOpen {
		for _, userID := range in.UserIDs {
			if err := authverify.CheckAccess(ctx, userID); err != nil {
				return nil, err
			}
		}
	}
	f.w.mu.Lock()
	f.w.atCalls = append(f.w.atCalls, proto.Clone(in).(*pbconv.SetConversationsReq))
	f.w.mu.Unlock()
	return &pbconv.SetConversationsResp{}, f.w.check("SetConversations")
}

func (f mtConvRPC) SetConversationMinSeq(_ context.Context, in *pbconv.SetConversationMinSeqReq, _ ...grpc.CallOption) (*pbconv.SetConversationMinSeqResp, error) {
	if err := f.w.check("SetConversationMinSeq"); err != nil {
		return nil, err
	}
	f.w.mu.Lock()
	defer f.w.mu.Unlock()
	f.w.minSeqs = append(f.w.minSeqs, in)
	return &pbconv.SetConversationMinSeqResp{}, nil
}

type mtHookCall struct {
	command string
	query   url.Values
	header  http.Header
	body    map[string]any
}

// mtHook is a business server which answers webhooks. Commands without a reply get "{}", which means go on.
type mtHook struct {
	mu    sync.Mutex
	calls []mtHookCall
	reply map[string]string
}

func (h *mtHarness) startHook(reply map[string]string) *mtHook {
	hook := &mtHook{reply: reply}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := mtHookCall{command: strings.TrimPrefix(r.URL.Path, "/"), query: r.URL.Query(), header: r.Header}
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &call.body)
		hook.mu.Lock()
		hook.calls = append(hook.calls, call)
		hook.mu.Unlock()
		if body, ok := hook.reply[call.command]; ok {
			_, _ = io.WriteString(w, body)
			return
		}
		_, _ = io.WriteString(w, "{}")
	}))
	h.t.Cleanup(srv.Close)
	h.s.webhookClient = webhook.NewWebhookClient(srv.URL, h.hooks)
	return hook
}

// called returns the calls of one command, after all async webhooks are done.
func (h *mtHarness) called(hook *mtHook, command string) []mtHookCall {
	h.t.Helper()
	h.flush()
	hook.mu.Lock()
	defer hook.mu.Unlock()
	var res []mtHookCall
	for _, c := range hook.calls {
		if c.command == command {
			res = append(res, c)
		}
	}
	return res
}

func newMTGroupCache(rpc mtGroupRPC) *rpccache.GroupLocalCache {
	return rpccache.NewGroupLocalCache(&rpcli.GroupClient{GroupClient: rpc}, &config.LocalCache{}, nil)
}
