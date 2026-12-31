package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
)

// msgStore is one conversation: messages by seq, visible limits and the calls that changed it.
type msgStore struct {
	database.Msg
	cache.MsgCache
	cache.SeqConversationCache
	cache.SeqUser
	ctrlCalls

	msgs                             map[int64]*model.MsgInfoModel
	minSeq, maxSeq                   int64
	userMin, userMax                 int64
	docs                             map[string]bool
	created                          []*model.MsgDocModel
	createErr, minErr, userMinSeqErr error
	last                             *model.MsgInfoModel
	lastErr                          error
}

func newMsgStore(count int) *msgStore {
	s := &msgStore{msgs: map[int64]*model.MsgInfoModel{}, maxSeq: int64(count), docs: map[string]bool{"c:0": true, "c:1": true}}
	for seq := int64(1); seq <= int64(count); seq++ {
		s.msgs[seq] = &model.MsgInfoModel{Msg: &model.MsgDataModel{
			Seq: seq, ClientMsgID: fmt.Sprintf("m%d", seq), Content: fmt.Sprintf("text %d", seq), ContentType: constant.Text, SendID: "bob", SenderNickname: "Bob", SendTime: seq * 10, SessionType: 1, Status: 2,
		}}
	}
	return s
}

func (s *msgStore) db() CommonMsgDatabase { return NewCommonMsgDatabase(s, s, s, s, &fakeProducer{}) }

// copyMsg returns a fresh value each time, because the controller changes what it gets.
func copyMsg(m *model.MsgInfoModel) *model.MsgInfoModel {
	res := *m
	if m.Msg != nil {
		msg := *m.Msg
		res.Msg = &msg
	}
	return &res
}

func (s *msgStore) GetMessageBySeqs(_ context.Context, id string, seqs []int64) ([]*model.MsgInfoModel, error) {
	if s.failAt == "GetMessageBySeqs" || id == "broken" {
		return nil, errCtrl
	}
	res := []*model.MsgInfoModel{}
	for _, seq := range seqs {
		if m, ok := s.msgs[seq]; ok {
			res = append(res, copyMsg(m))
		} else {
			res = append(res, &model.MsgInfoModel{})
		}
	}
	return res, nil
}
func (s *msgStore) DelMessageBySeqs(_ context.Context, id string, seqs []int64) error {
	return s.write("DelCache", id, seqs)
}
func (s *msgStore) UpdateMsg(_ context.Context, docID string, index int64, key string, _ any) (*mongo.UpdateResult, error) {
	if !s.docs[docID] {
		return &mongo.UpdateResult{}, nil
	}
	return &mongo.UpdateResult{MatchedCount: 1}, s.write("UpdateMsg", docID, index, key)
}
func (s *msgStore) Create(_ context.Context, doc *model.MsgDocModel) error {
	if s.createErr != nil {
		err := s.createErr
		s.createErr = nil
		s.docs[doc.DocID] = true
		return err
	}
	s.created = append(s.created, doc)
	return s.write("Create", doc.DocID)
}
func (s *msgStore) MarkSingleChatMsgsAsRead(_ context.Context, userID, docID string, indexes []int64) error {
	return s.write("MarkRead", userID, docID, indexes)
}
func (s *msgStore) DeleteMsgsInOneDocByIndex(_ context.Context, docID string, indexes []int) error {
	return s.write("Delete", docID, indexes)
}
func (s *msgStore) PushUnique(_ context.Context, docID string, index int64, key string, value any) (*mongo.UpdateResult, error) {
	return nil, s.write("PushUnique", docID, index, key, value)
}
func (s *msgStore) DeleteDoc(_ context.Context, docID string) error {
	return s.write("DeleteDoc", docID)
}
func (s *msgStore) FindOneByDocID(_ context.Context, docID string) (*model.MsgDocModel, error) {
	if docID != "c:0" {
		return nil, errs.Wrap(mongo.ErrNoDocuments)
	}
	doc := &model.MsgDocModel{DocID: docID, Msg: make([]*model.MsgInfoModel, 100)}
	for i := range doc.Msg {
		doc.Msg[i] = &model.MsgInfoModel{}
		if m, ok := s.msgs[int64(i+1)]; ok {
			doc.Msg[i] = copyMsg(m)
		}
	}
	return doc, nil
}
func (s *msgStore) GetMsgBySeqIndexIn1Doc(ctx context.Context, userID, _ string, seqs []int64) ([]*model.MsgInfoModel, error) {
	if s.failAt == "GetQuoted" {
		return nil, errCtrl
	}
	s.writes = append(s.writes, fmt.Sprint("GetQuoted ", seqs))
	res, _ := s.GetMessageBySeqs(ctx, "", seqs)
	for i, m := range res {
		if m.Msg == nil {
			res[i] = &model.MsgInfoModel{Msg: &model.MsgDataModel{Seq: seqs[i]}} // same as the real one
		} else if m.Revoke != nil {
			m.Msg.ContentType, m.Msg.Content = constant.MsgRevokeNotification, "revoked by "+m.Revoke.UserID
		}
	}
	return res, nil
}
func (s *msgStore) SearchMessage(context.Context, *pbmsg.SearchMessageReq) (int64, []*model.MsgInfoModel, error) {
	if s.failAt == "Search" {
		return 0, nil, errCtrl
	}
	return 9, []*model.MsgInfoModel{copyMsg(s.msgs[1]), copyMsg(s.msgs[2])}, nil
}
func (s *msgStore) GetOldestMsg(context.Context, string) (*model.MsgInfoModel, error) {
	return s.msgs[1], s.minErr
}
func (s *msgStore) GetNewestMsg(context.Context, string) (*model.MsgInfoModel, error) {
	return s.msgs[s.maxSeq], s.lastErr
}
func (s *msgStore) GetLastMessage(context.Context, string) (*model.MsgInfoModel, error) {
	return s.last, s.lastErr
}
func (s *msgStore) GetMinSeq(context.Context, string) (int64, error) {
	if s.failAt == "min" {
		return 0, errCtrl
	}
	return s.minSeq, s.minErr
}
func (s *msgStore) SetMinSeq(_ context.Context, id string, seq int64) error {
	return s.write("SetMinSeq", id, seq)
}
func (s *msgStore) GetMaxSeq(context.Context, string) (int64, error) {
	if s.failAt == "max" {
		return 0, errCtrl
	}
	return s.maxSeq, nil
}
func (s *msgStore) GetUserMinSeq(context.Context, string, string) (int64, error) {
	if s.failAt == "userMin" {
		return 0, errCtrl
	}
	return s.userMin, s.userMinSeqErr
}
func (s *msgStore) GetUserMaxSeq(context.Context, string, string) (int64, error) {
	if s.failAt == "userMax" {
		return 0, errCtrl
	}
	return s.userMax, nil
}
func (s *msgStore) SetUserMaxSeq(_ context.Context, id, userID string, seq int64) error {
	return s.write("SetUserMaxSeq", id, userID, seq)
}
func (s *msgStore) SetUserMinSeq(_ context.Context, id, userID string, seq int64) error {
	return s.write("SetUserMinSeq", id, userID, seq)
}
func (s *msgStore) SetUserReadSeq(_ context.Context, id, userID string, seq int64) error {
	return s.write("SetUserReadSeq", id, userID, seq)
}
func (s *msgStore) SetUserReadSeqToDB(_ context.Context, id, userID string, seq int64) error {
	return s.write("SetUserReadSeqToDB", id, userID, seq)
}
func (s *msgStore) SetUserReadSeqs(_ context.Context, userID string, seqs map[string]int64) error {
	return s.write("SetUserReadSeqs", userID, seqs)
}
func (s *msgStore) SetUserMinSeqs(_ context.Context, userID string, seqs map[string]int64) error {
	return s.write("SetUserMinSeqs", userID, seqs)
}

func seqsOf(msgs []*sdkws.MsgData) []int64 {
	res := []int64{}
	for _, m := range msgs {
		res = append(res, m.Seq)
	}
	return res
}

func TestMsgToMQ(t *testing.T) {
	producer := &fakeProducer{}
	db := NewCommonMsgDatabase(nil, nil, nil, nil, producer)
	want := newSeqMsgs(3, 1)[0]
	require.NoError(t, db.MsgToMQ(ctx0, "alice_bob", want))
	got := &sdkws.MsgData{}
	require.NoError(t, proto.Unmarshal(producer.sent[0].value, got))
	require.Equal(t, "alice_bob", producer.sent[0].key)
	require.True(t, proto.Equal(want, got))
	producer.err = errCtrl
	require.ErrorIs(t, db.MsgToMQ(ctx0, "k", want), errCtrl)
}

func TestRevokeMsg(t *testing.T) {
	revoke := &model.RevokeModel{UserID: "alice"}
	t.Run("marks the slot and drops the cache", func(t *testing.T) {
		s := newMsgStore(0)
		require.NoError(t, s.db().RevokeMsg(ctx0, "c", 101, revoke))
		require.Equal(t, []string{"UpdateMsg c:1 0 revoke", "DelCache c [101]"}, s.writes)
	})
	t.Run("message is not in the database yet", func(t *testing.T) {
		s := newMsgStore(0)
		require.NoError(t, s.db().RevokeMsg(ctx0, "c", 205, revoke))
		require.Equal(t, []string{"Create c:2", "DelCache c [205]"}, s.writes)
		require.Len(t, s.created[0].Msg, 100)
		require.Same(t, revoke, s.created[0].Msg[4].Revoke)
	})
	t.Run("another process creates the doc at the same time", func(t *testing.T) {
		s := newMsgStore(0)
		s.createErr = mongo.WriteException{WriteErrors: []mongo.WriteError{{Code: 11000}}}
		require.NoError(t, s.db().RevokeMsg(ctx0, "c", 205, revoke))
		require.Equal(t, []string{"UpdateMsg c:2 4 revoke", "DelCache c [205]"}, s.writes)
	})
	for _, failAt := range []string{"UpdateMsg", "DelCache"} {
		s := newMsgStore(0)
		s.failAt = failAt
		require.ErrorIs(t, s.db().RevokeMsg(ctx0, "c", 1, revoke), errCtrl)
	}
}

func TestBatchInsertBlock_RejectsWrongInput(t *testing.T) {
	db := newMsgStore(0).db().(*commonMsgDatabase)
	require.NoError(t, db.batchInsertBlock(ctx0, "c", nil, updateKeyMsg, 1))
	require.Error(t, db.batchInsertBlock(ctx0, "c", []any{"text"}, updateKeyMsg, 1))
	require.Error(t, db.batchInsertBlock(ctx0, "c", []any{&model.MsgDataModel{}}, updateKeyRevoke, 1))
	require.Error(t, db.batchInsertBlock(ctx0, "c", []any{&model.RevokeModel{}}, 99, 1))
	require.Error(t, db.batchInsertBlock(ctx0, "c", []any{&model.MsgDataModel{Seq: 5}}, updateKeyMsg, 1), "seq does not match the slot")
}

func TestMsgChanges_CoverSeveralDocsAndDropTheCache(t *testing.T) {
	seqs := []int64{99, 100, 101}
	for name, tt := range map[string]struct {
		call   func(CommonMsgDatabase) error
		writes []string
		failAt string
	}{
		"mark as read": {func(db CommonMsgDatabase) error { return db.MarkSingleChatMsgsAsRead(ctx0, "alice", "c", seqs) },
			[]string{"MarkRead alice c:0 [98 99]", "MarkRead alice c:1 [0]", "DelCache c [99 100 101]"}, "MarkRead"},
		"delete for everybody": {func(db CommonMsgDatabase) error { return db.DeleteMsgsPhysicalBySeqs(ctx0, "c", seqs) },
			[]string{"Delete c:0 [98 99]", "Delete c:1 [0]", "DelCache c [99 100 101]"}, "Delete"},
		"delete for one user": {func(db CommonMsgDatabase) error { return db.DeleteUserMsgsBySeqs(ctx0, "alice", "c", seqs) },
			[]string{"PushUnique c:0 98 del_list [alice]", "PushUnique c:0 99 del_list [alice]", "PushUnique c:1 0 del_list [alice]", "DelCache c [99 100 101]"}, "PushUnique"},
		"change content": {func(db CommonMsgDatabase) error { return db.UpdateMsg(ctx0, "c", &model.MsgDataModel{Seq: 101}) },
			[]string{"UpdateMsg c:1 0 msg", "DelCache c [101]"}, "UpdateMsg"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newMsgStore(0)
			require.NoError(t, tt.call(s.db()))
			require.ElementsMatch(t, tt.writes, s.writes)
			for _, failAt := range []string{tt.failAt, "DelCache"} {
				s = newMsgStore(0)
				s.failAt = failAt
				require.ErrorIs(t, tt.call(s.db()), errCtrl)
			}
		})
	}
}

func TestGetMsgBySeqsRange_Limits(t *testing.T) {
	tests := []struct {
		name                     string
		minSeq, userMin, userMax int64
		begin, end, num          int64
		want                     []int64
		wantMin, wantMax         int64
	}{
		{"whole range", 0, 0, 0, 1, 10, 100, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 0, 10},
		{"newest first when num is smaller", 0, 0, 0, 1, 10, 3, []int64{8, 9, 10}, 0, 10},
		{"exactly num", 0, 0, 0, 4, 6, 3, []int64{4, 5, 6}, 0, 10},
		{"end beyond the last message", 0, 0, 0, 9, 99, 100, []int64{9, 10}, 0, 10},
		{"cleared for everybody", 8, 0, 0, 1, 10, 100, []int64{8, 9, 10}, 8, 10},
		{"joined later", 2, 9, 0, 1, 10, 100, []int64{9, 10}, 9, 10},
		{"kicked member", 0, 0, 4, 1, 10, 100, []int64{1, 2, 3, 4}, 0, 4},
		{"user limit above the last message", 0, 0, 50, 9, 60, 100, []int64{9, 10}, 0, 10},
		{"nothing visible in the range", 8, 0, 0, 1, 5, 100, []int64{}, 0, 0},
		{"num is zero", 0, 0, 0, 1, 10, 0, []int64{}, 0, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newMsgStore(10)
			s.minSeq, s.userMin = tt.minSeq, tt.userMin
			minSeq, maxSeq, msgs, err := s.db().GetMsgBySeqsRange(ctx0, "alice", "c", tt.begin, tt.end, tt.num, tt.userMax)
			require.NoError(t, err)
			require.Equal(t, tt.want, seqsOf(msgs))
			require.Equal(t, []int64{tt.wantMin, tt.wantMax}, []int64{minSeq, maxSeq})
		})
	}
	t.Run("begin is after the last visible message", func(t *testing.T) {
		_, _, _, err := newMsgStore(10).db().GetMsgBySeqsRange(ctx0, "alice", "c", 6, 10, 5, 4)
		require.True(t, errs.ErrArgs.Is(err))
	})
	t.Run("no user limit is stored", func(t *testing.T) {
		s := newMsgStore(2)
		s.userMinSeqErr = redis.Nil
		_, _, msgs, err := s.db().GetMsgBySeqsRange(ctx0, "alice", "c", 1, 2, 5, 0)
		require.NoError(t, err)
		require.Len(t, msgs, 2)
	})
	for _, failAt := range []string{"userMin", "min", "max", "GetMessageBySeqs"} {
		s := newMsgStore(2)
		s.failAt = failAt
		_, _, _, err := s.db().GetMsgBySeqsRange(ctx0, "alice", "c", 1, 2, 5, 0)
		require.ErrorIs(t, err, errCtrl, failAt)
	}
}

func TestGetMsgBySeqs_ReturnsVisibleSeqsOnly(t *testing.T) {
	s := newMsgStore(10)
	s.minSeq, s.userMin, s.userMax = 2, 4, 8
	minSeq, maxSeq, msgs, err := s.db().GetMsgBySeqs(ctx0, "alice", "c", []int64{-1, 0, 3, 4, 8, 9, 11})
	require.NoError(t, err)
	require.Equal(t, []int64{4, 8}, []int64{minSeq, maxSeq})
	require.Equal(t, []int64{4, 8}, seqsOf(msgs))
	for _, failAt := range []string{"userMin", "min", "max", "userMax", "GetMessageBySeqs"} {
		s.failAt = failAt
		_, _, _, err = s.db().GetMsgBySeqs(ctx0, "alice", "c", []int64{4})
		require.ErrorIs(t, err, errCtrl, failAt)
	}
}

func TestGetMessagesBySeqWithBounds(t *testing.T) {
	const asc, desc = sdkws.PullOrder_PullOrderAsc, sdkws.PullOrder_PullOrderDesc
	for _, tt := range []struct {
		name   string
		seqs   []int64
		order  sdkws.PullOrder
		want   []int64
		isEnd  bool
		endSeq int64
	}{
		{"inside", []int64{5, 6}, asc, []int64{5, 6}, false, 0},
		{"older end reached", []int64{0, 3, 4, 5}, desc, []int64{4, 5}, true, 4},
		{"older messages while pulling newer ones", []int64{3, 4}, asc, []int64{4}, false, 0},
		{"newer end reached", []int64{8, 9}, asc, []int64{8}, true, 8},
		{"newer messages while pulling older ones", []int64{8, 9}, desc, []int64{8}, false, 0},
		{"nothing visible", []int64{1, 2}, desc, []int64{}, true, 4},
		{"empty request", nil, desc, []int64{}, false, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newMsgStore(10)
			s.minSeq, s.userMin, s.userMax = 2, 4, 8
			isEnd, endSeq, msgs, err := s.db().GetMessagesBySeqWithBounds(ctx0, "alice", "c", tt.seqs, tt.order)
			require.NoError(t, err)
			require.Equal(t, tt.want, seqsOf(msgs))
			require.Equal(t, tt.isEnd, isEnd)
			require.Equal(t, tt.endSeq, endSeq)
		})
	}
	for _, failAt := range []string{"userMin", "min", "max", "userMax", "GetMessageBySeqs"} {
		s := newMsgStore(2)
		s.failAt = failAt
		_, _, _, err := s.db().GetMessagesBySeqWithBounds(ctx0, "alice", "c", []int64{1}, asc)
		require.ErrorIs(t, err, errCtrl, failAt)
	}
}

func revokedDetail(t *testing.T, content string) *sdkws.MessageRevokedContent {
	t.Helper()
	var elem sdkws.NotificationElem
	require.NoError(t, json.Unmarshal([]byte(content), &elem))
	detail := &sdkws.MessageRevokedContent{}
	require.NoError(t, json.Unmarshal([]byte(elem.Detail), detail))
	return detail
}

func TestGetMessageBySeqs_HidesDeletedAndRevokedContent(t *testing.T) {
	s := newMsgStore(4)
	s.msgs[1].DelList = []string{"alice"}
	s.msgs[2].Revoke = &model.RevokeModel{UserID: "admin", Role: 100, Nickname: "Admin", Time: 77}
	s.msgs[3].IsRead = true
	msgs, err := s.db().GetMessageBySeqs(ctx0, "c", "alice", []int64{3, 1, 2, 9, 4})
	require.NoError(t, err)
	require.Equal(t, []int64{3, 1, 2, 9, 4}, seqsOf(msgs), "same order as asked")

	require.True(t, msgs[0].IsRead)
	require.Empty(t, msgs[1].Content)
	require.EqualValues(t, constant.MsgDeleted, msgs[1].Status)
	require.EqualValues(t, constant.MsgRevokeNotification, msgs[2].ContentType)
	require.NotContains(t, string(msgs[2].Content), "text 2")
	detail := revokedDetail(t, string(msgs[2].Content))
	require.Equal(t, []any{"admin", int32(100), "Admin", int64(77), "bob", "m2", int64(2)}, []any{detail.RevokerID, detail.RevokerRole, detail.RevokerNickname, detail.RevokeTime, detail.SourceMessageSendID, detail.ClientMsgID, detail.Seq})
	require.EqualValues(t, constant.MsgStatusHasDeleted, msgs[3].Status, "an unknown seq is a placeholder")
	require.Equal(t, "text 4", string(msgs[4].Content))
	require.False(t, msgs[4].IsRead)

	msgs, err = s.db().GetMessageBySeqs(ctx0, "c", "bob", []int64{1})
	require.NoError(t, err)
	require.Equal(t, "text 1", string(msgs[0].Content), "deleted for alice only")

	infos, err := s.db().GetMessageBySeqsDB(ctx0, "c", "alice", []int64{1, 2})
	require.NoError(t, err)
	require.Empty(t, infos[0].Msg.Content)
	require.EqualValues(t, constant.MsgRevokeNotification, infos[1].Msg.ContentType)
	s.failAt = "GetMessageBySeqs"
	_, err = s.db().GetMessageBySeqsDB(ctx0, "c", "alice", []int64{1})
	require.ErrorIs(t, err, errCtrl)
}

func TestGetMessageBySeqs_QuotedMessage(t *testing.T) {
	quote := func(seq int64, contentType int, content string) string {
		return fmt.Sprintf(`{"text":"look","quoteMessage":{"seq":%d,"contentType":%d,"content":%q}}`, seq, contentType, content)
	}
	tests := []struct {
		name, content string
		failAt        string
		wantType      int32
		wantContent   string
	}{
		{"still there", quote(1, constant.Text, "text 1"), "", constant.Text, "text 1"},
		{"revoked meanwhile", quote(2, constant.Text, "text 2"), "", constant.MsgRevokeNotification, "revoked by admin"},
		{"already marked as revoked", quote(0, constant.MsgRevokeNotification, "x"), "", constant.MsgRevokeNotification, "x"},
		{"old empty content is repaired", quote(0, constant.MsgRevokeNotification, "e30="), "", constant.MsgRevokeNotification, "{}"},
		{"lookup fails", quote(2, constant.Text, "text 2"), "GetQuoted", constant.Text, "text 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newMsgStore(3)
			s.failAt = tt.failAt
			s.msgs[2].Revoke = &model.RevokeModel{UserID: "admin"}
			s.msgs[3].Msg.ContentType, s.msgs[3].Msg.Content = constant.Quote, tt.content
			msgs, err := s.db().GetMessageBySeqs(ctx0, "c", "alice", []int64{3})
			require.NoError(t, err)
			var got struct {
				Text         string
				QuoteMessage struct {
					ContentType int32
					Content     string
				}
			}
			require.NoError(t, json.Unmarshal(msgs[0].Content, &got))
			require.Equal(t, "look", got.Text)
			require.Equal(t, tt.wantType, got.QuoteMessage.ContentType)
			require.Equal(t, tt.wantContent, got.QuoteMessage.Content)
		})
	}
	for _, content := range []string{"", "broken", `{"text":"no quote"}`} {
		s := newMsgStore(1)
		s.msgs[1].Msg.ContentType, s.msgs[1].Msg.Content = constant.Quote, content
		msgs, err := s.db().GetMessageBySeqs(ctx0, "c", "alice", []int64{1})
		require.NoError(t, err)
		require.Equal(t, content, string(msgs[0].Content))
	}
	t.Run("the same quoted message is read once", func(t *testing.T) {
		s := newMsgStore(3)
		for _, seq := range []int64{2, 3} {
			s.msgs[seq].Msg.ContentType, s.msgs[seq].Msg.Content = constant.Quote, quote(1, constant.Text, "text 1")
		}
		_, err := s.db().GetMessageBySeqs(ctx0, "c", "alice", []int64{2, 3})
		require.NoError(t, err)
		require.Equal(t, []string{"GetQuoted [1]"}, s.writes)
	})
}

func TestSetMinSeq_NeverGoesBack(t *testing.T) {
	for seq, want := range map[int64][]string{4: nil, 5: nil, 6: {"SetMinSeq c 6"}} {
		s := newMsgStore(9)
		s.minSeq = 5
		require.NoError(t, s.db().SetMinSeq(ctx0, "c", seq))
		require.Equal(t, want, s.writes)
	}
	s := newMsgStore(9)
	s.minErr = errs.Wrap(redis.Nil)
	require.NoError(t, s.db().SetMinSeq(ctx0, "c", 3))
	require.Empty(t, s.writes)
	s.minErr = errCtrl
	require.ErrorIs(t, s.db().SetMinSeq(ctx0, "c", 3), errCtrl)
}

func TestDeleteDoc(t *testing.T) {
	s := newMsgStore(0)
	require.NoError(t, s.db().DeleteDoc(ctx0, "si_a:b:2"))
	require.Equal(t, "DeleteDoc si_a:b:2", s.writes[0])
	seqs := make([]int64, 100)
	for i := range seqs {
		seqs[i] = int64(201 + i)
	}
	require.Equal(t, "DelCache si_a:b "+fmt.Sprint(seqs), s.writes[1])
	for _, id := range []string{"", "nocolon", ":1", "c:x"} {
		s = newMsgStore(0)
		require.Error(t, s.db().DeleteDoc(ctx0, id), id)
		require.Empty(t, s.writes)
	}
	s.failAt = "DeleteDoc"
	require.ErrorIs(t, s.db().DeleteDoc(ctx0, "c:1"), errCtrl)
	require.Empty(t, s.writes)
}

func TestMinMaxSeqInMongoAndCache(t *testing.T) {
	s := newMsgStore(7)
	s.minSeq = 3
	minDB, maxDB, minCache, maxCache, err := s.db().(*commonMsgDatabase).GetConversationMinMaxSeqInMongoAndCache(ctx0, "c")
	require.NoError(t, err)
	require.Equal(t, []int64{1, 7, 3, 7}, []int64{minDB, maxDB, minCache, maxCache})
	for _, failAt := range []string{"min", "max"} {
		s.failAt = failAt
		_, _, _, _, err = s.db().(*commonMsgDatabase).GetConversationMinMaxSeqInMongoAndCache(ctx0, "c")
		require.ErrorIs(t, err, errCtrl)
	}
	s.failAt, s.lastErr = "", errCtrl
	_, _, err = s.db().(*commonMsgDatabase).GetMongoMaxAndMinSeq(ctx0, "c")
	require.ErrorIs(t, err, errCtrl)
}

func TestSearchMessage_ShowsReadAndRevokedState(t *testing.T) {
	s := newMsgStore(2)
	s.msgs[1].IsRead = true
	s.msgs[2].Revoke = &model.RevokeModel{}
	total, msgs, err := s.db().SearchMessage(ctx0, &pbmsg.SearchMessageReq{})
	require.NoError(t, err)
	require.EqualValues(t, 9, total)
	require.True(t, msgs[0].MsgData.IsRead)
	require.False(t, msgs[0].IsRevoked)
	require.False(t, msgs[1].MsgData.IsRead)
	require.True(t, msgs[1].IsRevoked)
	s.failAt = "Search"
	_, _, err = s.db().SearchMessage(ctx0, &pbmsg.SearchMessageReq{})
	require.ErrorIs(t, err, errCtrl)
}

func TestFindOneByDocIDs_SkipsUnknownConversations(t *testing.T) {
	s := newMsgStore(3)
	delete(s.msgs, 1)
	msgs, err := s.db().FindOneByDocIDs(ctx0, []string{"c", "no-seq", "no-msg", "broken"}, map[string]int64{"c": 2, "no-msg": 1, "broken": 2})
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "m2", msgs["c"].ClientMsgID)
}

func TestGetLastMessage(t *testing.T) {
	last := func(userID string, change func(*msgStore)) (map[string]*sdkws.MsgData, error) {
		s := newMsgStore(5)
		s.last = copyMsg(s.msgs[5])
		change(s)
		return s.db().GetLastMessage(ctx0, []string{"c", "c"}, userID)
	}
	got, err := last("alice", func(*msgStore) {})
	require.NoError(t, err)
	require.Equal(t, "text 5", string(got["c"].Content))

	for name, change := range map[string]func(*msgStore){
		"no message":           func(s *msgStore) { s.last = nil },
		"empty slot":           func(s *msgStore) { s.last = &model.MsgInfoModel{} },
		"no doc":               func(s *msgStore) { s.lastErr = errs.Wrap(mongo.ErrNoDocuments) },
		"cleared by the user":  func(s *msgStore) { s.userMin = 6 },
		"cleared for everyone": func(s *msgStore) { s.minSeq = 6 },
	} {
		got, err = last("alice", change)
		require.NoError(t, err, name)
		require.Empty(t, got, name)
	}
	got, err = last("", func(s *msgStore) { s.userMin = 6 })
	require.NoError(t, err)
	require.Len(t, got, 1, "without a user no limit applies")

	got, err = last("alice", func(s *msgStore) { s.last.DelList = []string{"alice"} })
	require.NoError(t, err)
	require.Empty(t, got["c"].Content)
	got, err = last("alice", func(s *msgStore) { s.last.Revoke = &model.RevokeModel{UserID: "bob"} })
	require.NoError(t, err)
	require.EqualValues(t, constant.MsgRevokeNotification, got["c"].ContentType)

	for _, failAt := range []string{"userMin", "min"} {
		_, err = last("alice", func(s *msgStore) { s.failAt = failAt })
		require.ErrorIs(t, err, errCtrl)
	}
	_, err = last("alice", func(s *msgStore) { s.lastErr = errCtrl })
	require.ErrorIs(t, err, errCtrl)
}

func TestSeqSettings_ReachTheRightKey(t *testing.T) {
	s := newMsgStore(0)
	db := s.db()
	require.NoError(t, db.SetUserConversationsMaxSeq(ctx0, "c", "alice", 5))
	require.NoError(t, db.SetUserConversationsMinSeq(ctx0, "c", "alice", 6))
	require.NoError(t, db.SetUserConversationsMinSeqs(ctx0, "alice", map[string]int64{"c": 7}))
	require.NoError(t, db.SetHasReadSeq(ctx0, "alice", "c", 8))
	require.NoError(t, db.UserSetHasReadSeqs(ctx0, "alice", map[string]int64{"c": 9}))
	require.Equal(t, []string{"SetUserMaxSeq c alice 5", "SetUserMinSeq c alice 6", "SetUserMinSeqs alice map[c:7]", "SetUserReadSeq c alice 8", "SetUserReadSeqs alice map[c:9]"}, s.writes)
}

func TestMsgTransfer_ReadSeqs(t *testing.T) {
	s := newMsgStore(0)
	db, err := NewMsgTransferDatabase(s, s, s, s, nil, nil)
	require.NoError(t, err)
	require.NoError(t, db.SetHasReadSeqs(ctx0, "c", map[string]int64{"alice": 3}))
	require.NoError(t, db.SetHasReadSeqToDB(ctx0, "c", map[string]int64{"alice": 4}))
	require.NoError(t, db.SetHasReadSeqs(ctx0, "c", nil))
	require.NoError(t, db.DeleteMessagesFromCache(ctx0, "c", []int64{1, 2}))
	require.Equal(t, []string{"SetUserReadSeq c alice 3", "SetUserReadSeqToDB c alice 4", "DelCache c [1 2]"}, s.writes)
	s.failAt = "SetUserReadSeq"
	require.ErrorIs(t, db.SetHasReadSeqs(ctx0, "c", map[string]int64{"alice": 3}), errCtrl)
	s.failAt = "SetUserReadSeqToDB"
	require.ErrorIs(t, db.SetHasReadSeqToDB(ctx0, "c", map[string]int64{"alice": 3}), errCtrl)
}

// KNOWN ISSUE, current behavior.
// A member who was kicked or left may only read up to the own max seq. GetLastMessage checks the
// lower limit only, so this user still gets the newest message of the group.
func TestKnownIssue_LastMessageIsVisibleToAKickedMember(t *testing.T) {
	s := newMsgStore(5)
	s.userMax, s.last = 3, copyMsg(s.msgs[5])
	got, err := s.db().GetLastMessage(ctx0, []string{"c"}, "alice")
	require.NoError(t, err)
	require.Equal(t, "text 5", string(got["c"].Content))
	_, _, visible, err := s.db().GetMsgBySeqs(ctx0, "alice", "c", []int64{5})
	require.NoError(t, err)
	require.Empty(t, visible, "the normal way of reading refuses the same message")
}

func TestFindOneByDocIDs_HidesWhatTheUserMayNotRead(t *testing.T) {
	ctx := mcontext.WithOpUserIDContext(ctx0, "alice")
	find := func(change func(*msgStore)) *sdkws.MsgData {
		s := newMsgStore(3)
		change(s)
		msgs, err := s.db().FindOneByDocIDs(ctx, []string{"c"}, map[string]int64{"c": 3})
		require.NoError(t, err)
		return msgs["c"]
	}
	require.Equal(t, "text 3", string(find(func(*msgStore) {}).Content))

	revoked := find(func(s *msgStore) { s.msgs[3].Revoke = &model.RevokeModel{UserID: "bob"} })
	require.EqualValues(t, constant.MsgRevokeNotification, revoked.ContentType)
	require.NotContains(t, string(revoked.Content), "text 3")

	require.Nil(t, find(func(s *msgStore) { s.msgs[3].DelList = []string{"alice"} }), "deleted by the user")
	require.NotNil(t, find(func(s *msgStore) { s.msgs[3].DelList = []string{"bob"} }), "deleted by somebody else")
	require.Nil(t, find(func(s *msgStore) { s.userMax = 2 }), "sent after the user left")
	require.Nil(t, find(func(s *msgStore) { s.userMin = 4 }), "cleared by the user")
}
