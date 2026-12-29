package jssdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/jssdk"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/mcontext"
)

var errJSDownstream = errors.New("downstream failed")

type jsConv struct {
	id               string
	maxSeq, read     int64
	minSeq, lastTime int64
	userID, groupID  string
	pinned           bool
	noRecord         bool // the message service knows it, the conversation service does not
	lastDeleted      bool
	allDeleted       bool
}

// jsBackend answers all RPC services from one list of conversations.
type jsBackend struct {
	grpc.ClientConnInterface
	convs []jsConv
	fail  string // this method fails
	calls []string
	reqs  map[string]proto.Message
}

func (b *jsBackend) Invoke(_ context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	name := method[strings.LastIndex(method, "/")+1:]
	b.calls = append(b.calls, name)
	if b.reqs == nil {
		b.reqs = map[string]proto.Message{}
	}
	b.reqs[name] = proto.Clone(args.(proto.Message))
	if strings.EqualFold(name, b.fail) {
		return errJSDownstream
	}
	byID := map[string]jsConv{}
	for _, c := range b.convs {
		byID[c.id] = c
	}
	switch r := reply.(type) {
	case *conversation.GetConversationIDsResp:
		for _, c := range b.convs {
			r.ConversationIDs = append(r.ConversationIDs, c.id)
		}
	case *conversation.GetPinnedConversationIDsResp:
		for _, c := range b.convs {
			if c.pinned {
				r.ConversationIDs = append(r.ConversationIDs, c.id)
			}
		}
	case *conversation.GetConversationsResp:
		for _, id := range args.(*conversation.GetConversationsReq).ConversationIDs {
			if c, ok := byID[id]; ok && !c.noRecord {
				r.Conversations = append(r.Conversations, &conversation.Conversation{ConversationID: id, OwnerUserID: "alice",
					UserID: c.userID, GroupID: c.groupID, MinSeq: c.minSeq})
			}
		}
	case *msg.GetActiveConversationResp:
		for _, c := range b.convs {
			if c.maxSeq > 0 {
				r.Conversations = append(r.Conversations, &msg.ActiveConversation{ConversationID: c.id, LastTime: c.lastTime, MaxSeq: c.maxSeq})
			}
		}
	case *msg.SeqsInfoResp:
		r.MaxSeqs = map[string]int64{}
		for _, c := range b.convs {
			if name == "GetHasReadSeqs" {
				r.MaxSeqs[c.id] = c.read
			} else {
				r.MaxSeqs[c.id] = c.maxSeq
			}
		}
	case *msg.GetSeqMessageResp:
		r.Msgs = map[string]*sdkws.PullMsgs{}
		for _, s := range args.(*msg.GetSeqMessageReq).Conversations {
			m := &sdkws.MsgData{Seq: s.Seqs[0], ServerMsgID: s.ConversationID}
			if byID[s.ConversationID].lastDeleted {
				m.Status = constant.MsgStatusHasDeleted
			}
			r.Msgs[s.ConversationID] = &sdkws.PullMsgs{Msgs: []*sdkws.MsgData{m}}
		}
	case *msg.GetLastMessageResp:
		r.Msgs = map[string]*sdkws.MsgData{}
		for _, id := range args.(*msg.GetLastMessageReq).ConversationIDs {
			if !byID[id].allDeleted {
				r.Msgs[id] = &sdkws.MsgData{Seq: byID[id].maxSeq - 1, ServerMsgID: id}
			}
		}
	case *user.GetDesignateUsersResp:
		for _, id := range args.(*user.GetDesignateUsersReq).UserIDs {
			r.UsersInfo = append(r.UsersInfo, &sdkws.UserInfo{UserID: id})
		}
	case *relation.GetFriendInfoResp:
		r.FriendInfos = []*relation.FriendInfoOnly{{FriendUserID: "bob", Remark: "Bobby"}}
	case *group.GetGroupsInfoResp:
		for _, id := range args.(*group.GetGroupsInfoReq).GroupIDs {
			r.GroupInfos = append(r.GroupInfos, &sdkws.GroupInfo{GroupID: id})
		}
	default:
		return fmt.Errorf("unexpected call %s", method)
	}
	return nil
}

func newJS(b *jsBackend) *JSSdk {
	return NewJSSdkApi(rpcli.NewUserClient(b), rpcli.NewRelationClient(b), rpcli.NewGroupClient(b), rpcli.NewConversationClient(b), rpcli.NewMsgClient(b))
}

func jsCtx() context.Context { return mcontext.SetOpUserID(context.Background(), "alice") }

func jsIDs(list []*jssdk.ConversationMsg) []string {
	ids := []string{}
	for _, c := range list {
		ids = append(ids, c.Conversation.ConversationID)
	}
	return ids
}

var jsConvs = []jsConv{
	{id: "si_old", maxSeq: 10, read: 4, lastTime: 100, userID: "bob"},
	{id: "sg_new", maxSeq: 5, read: 5, lastTime: 300, groupID: "g1"},
	{id: "si_pinned", maxSeq: 3, read: 1, lastTime: 50, userID: "carol", pinned: true},
	{id: "si_empty", userID: "dave"},
}

func TestActiveConversations_OrderAndContent(t *testing.T) {
	b := &jsBackend{convs: jsConvs}
	resp, err := newJS(b).getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{OwnerUserID: "mallory"})
	require.NoError(t, err)
	assert.Equal(t, []string{"si_pinned", "sg_new", "si_old"}, jsIDs(resp.Conversations), "pinned first, then the latest")
	assert.EqualValues(t, 6+0+2, resp.UnreadCount)
	assert.Equal(t, "alice", b.reqs["GetConversationIDs"].(*conversation.GetConversationIDsReq).UserID, "nobody else's list can be read")

	old := resp.Conversations[2]
	assert.EqualValues(t, 10, old.MaxSeq)
	assert.EqualValues(t, 4, old.ReadSeq)
	assert.EqualValues(t, 10, old.LastMsg.Seq)
	assert.Equal(t, "bob", old.User.UserID)
	assert.Equal(t, "Bobby", old.Friend.Remark)
	assert.Nil(t, old.Group)
	assert.Nil(t, resp.Conversations[0].Friend, "carol is not a friend")
	assert.Equal(t, "g1", resp.Conversations[1].Group.GroupID)
	assert.Nil(t, resp.Conversations[1].User)
}

func TestActiveConversations_Count(t *testing.T) {
	var convs []jsConv
	for i := range 600 {
		convs = append(convs, jsConv{id: fmt.Sprint("c", i), maxSeq: 1, lastTime: int64(i), groupID: "g"})
	}
	for count, want := range map[int64]int{-1: 100, 0: 100, 1: 1, 500: 500, 501: 100} {
		resp, err := newJS(&jsBackend{convs: convs}).getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{Count: count})
		require.NoError(t, err)
		assert.Len(t, resp.Conversations, want, "count %d", count)
		assert.Equal(t, "c599", resp.Conversations[0].Conversation.ConversationID)
		assert.EqualValues(t, 600, resp.UnreadCount, "unread messages of all conversations, not only of the page")
	}
}

func TestActiveConversations_NothingToShow(t *testing.T) {
	for _, convs := range [][]jsConv{nil, {{id: "si_empty", userID: "dave"}}, {{id: "gone", maxSeq: 1, noRecord: true}}} {
		resp, err := newJS(&jsBackend{convs: convs}).getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{})
		require.NoError(t, err)
		assert.Empty(t, resp.Conversations)
	}
}

func TestActiveConversations_SkipsCallsThatAreNotNeeded(t *testing.T) {
	b := &jsBackend{convs: jsConvs[1:2]}
	_, err := newJS(b).getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{})
	require.NoError(t, err)
	assert.Equal(t, []string{"GetConversationIDs", "GetActiveConversation", "GetHasReadSeqs", "GetConversations", "GetSeqMessage", "getGroupsInfo"}, b.calls)
}

func TestConversations_ByID(t *testing.T) {
	b := &jsBackend{convs: jsConvs}
	resp, err := newJS(b).getConversations(jsCtx(), &jssdk.GetConversationsReq{OwnerUserID: "mallory", ConversationIDs: []string{"si_old", "si_empty", "no such"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"si_old"}, jsIDs(resp.Conversations), "a conversation without messages is left out")
	assert.Equal(t, "alice", b.reqs["GetConversations"].(*conversation.GetConversationsReq).OwnerUserID)
	assert.Equal(t, []string{"si_old", "si_empty"}, b.reqs["GetMaxSeqs"].(*msg.GetMaxSeqsReq).ConversationIDs, "only the caller's own conversations are read")

	for _, ids := range [][]string{nil, {"no such"}} {
		resp, err = newJS(b).getConversations(jsCtx(), &jssdk.GetConversationsReq{ConversationIDs: ids})
		require.NoError(t, err)
		assert.Empty(t, resp.Conversations)
	}
}

func TestConversations_LastMessageVisibility(t *testing.T) {
	for _, tc := range []struct {
		name string
		conv jsConv
		seq  int64 // 0: not shown
	}{
		{"seq equals minSeq", jsConv{maxSeq: 5, minSeq: 5}, 5},
		{"cleared up to minSeq", jsConv{maxSeq: 5, minSeq: 6}, 0},
		{"last one deleted, the one before is shown", jsConv{maxSeq: 5, lastDeleted: true}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.conv.id, tc.conv.groupID = "c", "g"
			js := newJS(&jsBackend{convs: []jsConv{tc.conv}})
			byID, err := js.getConversations(jsCtx(), &jssdk.GetConversationsReq{ConversationIDs: []string{"c"}})
			require.NoError(t, err)
			active, err := js.getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{})
			require.NoError(t, err)
			for _, list := range [][]*jssdk.ConversationMsg{byID.Conversations, active.Conversations} {
				if tc.seq == 0 {
					assert.Empty(t, list)
				} else if assert.Len(t, list, 1) {
					assert.Equal(t, tc.seq, list[0].LastMsg.Seq)
				}
			}
		})
	}
}

func TestConversations_AllMessagesDeletedIsLikeEmpty(t *testing.T) {
	js := newJS(&jsBackend{convs: []jsConv{{id: "c", groupID: "g", maxSeq: 5, lastDeleted: true, allDeleted: true}, {id: "d", groupID: "g", maxSeq: 5, lastDeleted: true}}})
	byID, err := js.getConversations(jsCtx(), &jssdk.GetConversationsReq{ConversationIDs: []string{"c", "d"}})
	require.NoError(t, err)
	active, err := js.getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{})
	require.NoError(t, err)
	assert.Equal(t, []string{"d"}, jsIDs(byID.Conversations))
	assert.Equal(t, []string{"d"}, jsIDs(active.Conversations))
}

func TestUnreadCount_IgnoresClearedMessages(t *testing.T) {
	for _, tc := range []struct{ maxSeq, minSeq, read, want int64 }{
		{5, 6, 0, 0}, {5, 5, 0, 1}, {5, 4, 0, 2}, {5, 2, 4, 1}, {5, 0, 0, 5}, {5, 0, 9, 0},
	} {
		// "z" is not on the first page of the active conversations, but its messages count too.
		js := newJS(&jsBackend{convs: []jsConv{{id: "a", groupID: "g", maxSeq: 1, read: 1, lastTime: 2},
			{id: "z", groupID: "g", maxSeq: tc.maxSeq, minSeq: tc.minSeq, read: tc.read, lastTime: 1}}})
		byID, err := js.getConversations(jsCtx(), &jssdk.GetConversationsReq{ConversationIDs: []string{"a", "z"}})
		require.NoError(t, err)
		assert.Equal(t, tc.want, byID.UnreadCount, "%+v", tc)
		active, err := js.getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{Count: 1})
		require.NoError(t, err)
		assert.Equal(t, []string{"a"}, jsIDs(active.Conversations))
		assert.Equal(t, tc.want, active.UnreadCount, "%+v", tc)
	}
}

func TestDownstreamFailures(t *testing.T) {
	convs := append([]jsConv{{id: "c", groupID: "g", maxSeq: 5, lastDeleted: true}}, jsConvs...)
	for _, method := range []string{"GetConversationIDs", "GetActiveConversation", "GetHasReadSeqs", "GetPinnedConversationIDs",
		"GetConversations", "GetSeqMessage", "getDesignateUsers", "getFriendInfo", "getGroupsInfo"} {
		_, err := newJS(&jsBackend{convs: convs, fail: method}).getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{})
		assert.ErrorIs(t, err, errJSDownstream, method)
	}
	for _, method := range []string{"GetConversations", "GetMaxSeqs", "GetHasReadSeqs", "GetSeqMessage", "getDesignateUsers", "getFriendInfo", "getGroupsInfo"} {
		_, err := newJS(&jsBackend{convs: convs, fail: method}).getConversations(jsCtx(), &jssdk.GetConversationsReq{ConversationIDs: []string{"c", "si_old"}})
		assert.ErrorIs(t, err, errJSDownstream, method)
	}
	// Without a replacement for a deleted last message the list is still shown.
	resp, err := newJS(&jsBackend{convs: convs, fail: "GetLastMessage"}).getActiveConversations(jsCtx(), &jssdk.GetActiveConversationsReq{})
	require.NoError(t, err)
	assert.Len(t, resp.Conversations, 4)
}

func TestHTTP_JSONAndProtobuf(t *testing.T) {
	js := newJS(&jsBackend{convs: jsConvs})
	r := gin.New()
	r.Use(func(c *gin.Context) { c.Set(constant.OpUserID, "alice") })
	r.POST("/active", js.GetActiveConversations)
	r.POST("/list", js.GetConversations)
	post := func(path, contentType string, body []byte) (code int, data json.RawMessage) {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", contentType)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		var out struct {
			ErrCode int
			Data    json.RawMessage
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
		return out.ErrCode, out.Data
	}
	for _, contentType := range []string{"", "application/json", "application/json; charset=utf-8"} {
		code, data := post("/active", contentType, []byte(`{"count":1}`))
		require.Zero(t, code)
		var resp jssdk.GetActiveConversationsResp
		require.NoError(t, json.Unmarshal(data, &resp))
		assert.Equal(t, []string{"si_pinned"}, jsIDs(resp.Conversations))
	}
	req, _ := proto.Marshal(&jssdk.GetConversationsReq{ConversationIDs: []string{"si_old"}})
	for _, contentType := range []string{"application/protobuf", "application/x-protobuf"} {
		code, data := post("/list", contentType, req)
		require.Zero(t, code)
		var b []byte
		require.NoError(t, json.Unmarshal(data, &b))
		var resp jssdk.GetConversationsResp
		require.NoError(t, proto.Unmarshal(b, &resp))
		assert.Equal(t, []string{"si_old"}, jsIDs(resp.Conversations))
	}
	code, _ := post("/list", "text/plain", []byte("{}"))
	assert.Equal(t, 1001, code)
	code, _ = post("/list", "application/json", []byte("x"))
	assert.Equal(t, 1001, code)
	code, _ = post("/list", "application/protobuf", []byte{0xff})
	assert.NotZero(t, code)

	js.msgClient = rpcli.NewMsgClient(&jsBackend{fail: "GetMaxSeqs"})
	code, _ = post("/list", "application/json", []byte(`{"conversationIDs":["si_old"]}`))
	assert.Equal(t, 500, code)

	hr := httptest.NewRequest(http.MethodPost, "/list", iotest.ErrReader(errJSDownstream))
	hr.Header.Set("Content-Type", "application/protobuf")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, hr)
	assert.Contains(t, rec.Body.String(), `"errCode":500`)
}

func TestField(t *testing.T) {
	fn := func(err error) func(context.Context, *int, ...grpc.CallOption) (*string, error) {
		return func(context.Context, *int, ...grpc.CallOption) (*string, error) { s := "abc"; return &s, err }
	}
	length := func(s *string) int { return len(*s) }
	n, err := field(context.Background(), fn(nil), nil, length)
	assert.NoError(t, err)
	assert.Equal(t, 3, n)
	n, err = field(context.Background(), fn(errJSDownstream), nil, length)
	assert.ErrorIs(t, err, errJSDownstream)
	assert.Zero(t, n)
}
