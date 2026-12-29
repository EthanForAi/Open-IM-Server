package push

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/options"
	"github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/rpccache"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	pbconv "github.com/openimsdk/protocol/conversation"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/msggateway"
	pbpush "github.com/openimsdk/protocol/push"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/discovery"
	"github.com/openimsdk/tools/mcontext"
)

// gapVendor records the whole vendor request and can fail.
type gapVendor struct {
	calls          int
	userIDs        []string
	title, content string
	opts           *options.Opts
	err            error
}

func (v *gapVendor) Push(_ context.Context, userIDs []string, title, content string, opts *options.Opts) error {
	v.calls++
	v.userIDs, v.title, v.content, v.opts = userIDs, title, content, opts
	return v.err
}

// gapWebhook answers each command with a fixed body and records the requests.
type gapWebhook struct {
	replies  map[string]string
	requests map[string]map[string]any
}

func newGapWebhook(t *testing.T, f *pushFixture, replies map[string]string) *gapWebhook {
	w := &gapWebhook{replies: replies, requests: map[string]map[string]any{}}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		body := map[string]any{}
		_ = json.Unmarshal(data, &body)
		command := r.URL.Path[1:]
		w.requests[command] = body
		reply := w.replies[command]
		if reply == "" {
			reply = `{}`
		}
		_, _ = io.WriteString(rw, reply)
	}))
	t.Cleanup(srv.Close)
	f.h.webhookClient = webhook.NewWebhookClient(srv.URL)
	on := config.BeforeConfig{Enable: true, Timeout: 3}
	f.h.config.WebhooksConfig.BeforeOnlinePush = on
	f.h.config.WebhooksConfig.BeforeGroupOnlinePush = on
	f.h.config.WebhooksConfig.BeforeOfflinePush = on
	return w
}

const gapReject = `{"actionCode":0,"nextCode":1,"errCode":5001,"errMsg":"no"}`

func gapNotification(t *testing.T, contentType int32, tips any) *sdkws.MsgData {
	t.Helper()
	detail, err := json.Marshal(tips)
	require.NoError(t, err)
	content, err := json.Marshal(&sdkws.NotificationElem{Detail: string(detail)})
	require.NoError(t, err)
	m := groupMsg(map[string]bool{constant.IsOfflinePush: false, constant.IsNotNotification: false})
	m.ContentType, m.Content = contentType, content
	return m
}

// gapDismissRPC records the request that clears the members of a dismissed group.
type gapDismissRPC struct {
	fakeGroupRPC
	req    *pbgroup.DismissGroupReq
	opUser string
}

func (f *gapDismissRPC) DismissGroup(ctx context.Context, in *pbgroup.DismissGroupReq, _ ...grpc.CallOption) (*pbgroup.DismissGroupResp, error) {
	f.req, f.opUser = in, mcontext.GetOpUserID(ctx)
	return &pbgroup.DismissGroupResp{}, nil
}

func TestOfflinePushInfo_TitleAndContentPerContentType(t *testing.T) {
	tests := []struct {
		name        string
		contentType int32
		info        *sdkws.OfflinePushInfo
		title, body string
	}{
		{"text", constant.Text, nil, "[TEXT]", "[TEXT]"},
		{"picture", constant.Picture, nil, "[PICTURE]", "[PICTURE]"},
		{"voice", constant.Voice, nil, "[VOICE]", "[VOICE]"},
		{"video", constant.Video, nil, "[VIDEO]", "[VIDEO]"},
		{"file", constant.File, nil, "[File]", "[File]"},
		{"call invitation", constant.SignalingNotification, nil, "[SIGNALINVITE]", "[SIGNALINVITE]"},
		{"anything else", constant.Custom, nil, "[NEWMSG]", "[NEWMSG]"},
		{"sender's title and text", constant.Text, &sdkws.OfflinePushInfo{Title: "Alice", Desc: "hello"}, "Alice", "hello"},
		{"only a title", constant.Text, &sdkws.OfflinePushInfo{Title: "Alice"}, "Alice", "Alice"},
		{"only a text", constant.Text, &sdkws.OfflinePushInfo{Desc: "hello"}, "[TEXT]", "hello"},
		{"at message with a title", constant.AtText, &sdkws.OfflinePushInfo{Title: "Alice", Desc: "@you"}, "Alice", "@you"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vendor := &gapVendor{}
			f := newPushFixture()
			f.h.offlinePusher = vendor
			m := singleMsg(nil)
			m.ContentType, m.OfflinePushInfo = tt.contentType, tt.info
			f.handle(t, m)
			require.Equal(t, []string{"bob"}, vendor.userIDs)
			require.Equal(t, []string{tt.title, tt.body}, []string{vendor.title, vendor.content})

			// Group messages take the queue and are built by the other handler: same result.
			vendor2 := &gapVendor{}
			gapHandleOffline(t, vendor2, m, []string{"bob"})
			require.Equal(t, []string{tt.title, tt.body}, []string{vendor2.title, vendor2.content})
		})
	}
}

func gapHandleOffline(t *testing.T, vendor *gapVendor, m *sdkws.MsgData, userIDs []string) {
	t.Helper()
	data, err := proto.Marshal(&pbpush.PushMsgReq{MsgData: m, UserIDs: userIDs})
	require.NoError(t, err)
	NewOfflinePushConsumerHandler(vendor).HandleMsg2OfflinePush(context.Background(), data)
}

func TestOfflinePushInfo_OptionsReachTheVendor(t *testing.T) {
	m := singleMsg(nil)
	m.OfflinePushInfo = &sdkws.OfflinePushInfo{Title: "t", Desc: "d", Ex: "extra", IOSPushSound: "ding", IOSBadgeCount: true}
	want := &options.Opts{Signal: &options.Signal{ClientMsgID: "c1"}, IOSPushSound: "ding", IOSBadgeCount: true, Ex: "extra"}

	vendor := &gapVendor{}
	f := newPushFixture()
	f.h.offlinePusher = vendor
	f.handle(t, m)
	require.Equal(t, want, vendor.opts)

	vendor = &gapVendor{}
	gapHandleOffline(t, vendor, m, []string{"bob", "carol"})
	require.Equal(t, want, vendor.opts)
	require.Equal(t, []string{"bob", "carol"}, vendor.userIDs)
}

func TestOfflinePushQueue_IgnoresUnusableData(t *testing.T) {
	vendor := &gapVendor{}
	h := NewOfflinePushConsumerHandler(vendor)
	require.NotPanics(t, func() { h.HandleMsg2OfflinePush(context.Background(), []byte("broken")) })
	gapHandleOffline(t, vendor, nil, []string{"bob"})
	gapHandleOffline(t, vendor, singleMsg(nil), nil)
	require.Zero(t, vendor.calls)
}

func TestOfflinePushQueue_VendorFailureIsNotRetried(t *testing.T) {
	vendor := &gapVendor{err: errors.New("vendor down")}
	m := singleMsg(nil)
	m.Status = constant.MsgStatusSending
	require.NotPanics(t, func() { gapHandleOffline(t, vendor, m, []string{"bob"}) })
	require.Equal(t, 1, vendor.calls)
}

func TestPushSingle_VendorFailureDoesNotFailTheMessage(t *testing.T) {
	f := newPushFixture()
	f.h.offlinePusher = &gapVendor{err: errors.New("vendor down")}
	require.NoError(t, f.h.Push2User(context.Background(), []string{"bob"}, singleMsg(nil)))
}

func TestPush_ReceiversSeeTheMessageAsSent(t *testing.T) {
	for status, want := range map[int32]int32{
		constant.MsgStatusSending:     constant.MsgStatusSendSuccess,
		constant.MsgStatusSendSuccess: constant.MsgStatusSendSuccess,
		constant.MsgStatusHasDeleted:  constant.MsgStatusHasDeleted,
	} {
		f := newPushFixture("bob")
		m := singleMsg(nil)
		m.Status = status
		f.handle(t, m)
		require.Equal(t, want, f.online.msg.Status)
	}
}

func TestPush_CallParticipantChangesAreNeverPushedOffline(t *testing.T) {
	for _, contentType := range []int32{constant.RoomParticipantsConnectedNotification, constant.RoomParticipantsDisconnectedNotification} {
		f := newPushFixture()
		m := singleMsg(nil)
		m.ContentType = contentType
		f.handle(t, m)
		m = groupMsg(nil)
		m.ContentType = contentType
		f.handle(t, m)
		require.Empty(t, f.offline.userIDs)
		require.Empty(t, f.db.userIDs)
	}
}

func TestPush_NotificationSessionReachesTheReceiver(t *testing.T) {
	f := newPushFixture()
	m := singleMsg(nil)
	m.SessionType = constant.NotificationChatType
	f.handle(t, m)
	require.Equal(t, []string{"bob"}, f.offline.userIDs)
}

func TestPushGroup_NobodyIsPushedOfflineWhenMuteStateIsUnknown(t *testing.T) {
	f := newPushFixture("bob")
	f.h.conversationClient = &rpcli.ConversationClient{ConversationClient: gapBrokenConv{}}
	require.Error(t, f.h.Push2Group(context.Background(), "g1", groupMsg(nil)))
	require.Equal(t, []string{"bob"}, f.online.pushed, "online members are still reached")
	require.Empty(t, f.db.userIDs)
}

type gapBrokenConv struct{ pbconv.ConversationClient }

func (gapBrokenConv) GetConversationOfflinePushUserIDs(context.Context, *pbconv.GetConversationOfflinePushUserIDsReq, ...grpc.CallOption) (*pbconv.GetConversationOfflinePushUserIDsResp, error) {
	return nil, errors.New("conversation rpc down")
}

func (gapBrokenConv) SetConversationMaxSeq(context.Context, *pbconv.SetConversationMaxSeqReq, ...grpc.CallOption) (*pbconv.SetConversationMaxSeqResp, error) {
	return nil, errors.New("conversation rpc down")
}

type gapBrokenGroup struct{ pbgroup.GroupClient }

func (gapBrokenGroup) GetGroupMemberUserIDs(context.Context, *pbgroup.GetGroupMemberUserIDsReq, ...grpc.CallOption) (*pbgroup.GetGroupMemberUserIDsResp, error) {
	return nil, errors.New("group rpc down")
}

func TestPushGroup_MemberListUnavailable(t *testing.T) {
	f := newPushFixture("bob")
	f.h.groupLocalCache = rpccache.NewGroupLocalCache(&rpcli.GroupClient{GroupClient: gapBrokenGroup{}}, &config.LocalCache{}, nil)
	require.Error(t, f.h.Push2Group(context.Background(), "g1", groupMsg(nil)))
	require.Empty(t, f.online.pushed)
	require.Empty(t, f.db.userIDs)
}

func TestPushGroup_QueueFailureDoesNotFailTheOnlinePush(t *testing.T) {
	f := newPushFixture("bob")
	f.h.pushDatabase = gapBrokenQueue{}
	require.NoError(t, f.h.Push2Group(context.Background(), "g1", groupMsg(nil)))
	require.Equal(t, []string{"bob"}, f.online.pushed)
}

type gapBrokenQueue struct{ controller.PushDatabase }

func (gapBrokenQueue) MsgToOfflinePushMQ(context.Context, string, []string, *sdkws.MsgData) error {
	return errors.New("queue down")
}

func TestPushGroup_MemberWhoLeftIsStillNotified(t *testing.T) {
	f := newPushFixture("bob", "erin")
	f.handle(t, gapNotification(t, constant.MemberQuitNotification, &sdkws.MemberQuitTips{QuitUser: &sdkws.GroupMemberFullInfo{UserID: "erin"}}))
	require.ElementsMatch(t, []string{"bob", "erin"}, f.online.pushed)
	require.Len(t, f.conv.maxSeq, 1)
	require.Equal(t, []string{"erin"}, f.conv.maxSeq[0].OwnerUserID)
	require.Equal(t, int64(42), f.conv.maxSeq[0].MaxSeq)
}

func gapKick(t *testing.T) *sdkws.MsgData {
	return gapNotification(t, constant.MemberKickedNotification, &sdkws.MemberKickedTips{KickedUserList: []*sdkws.GroupMemberFullInfo{{UserID: "erin"}, {UserID: "frank"}}})
}

func TestPushGroup_BrokenMembershipNotificationStillReachesMembers(t *testing.T) {
	quit := gapNotification(t, constant.MemberQuitNotification, &sdkws.MemberQuitTips{QuitUser: &sdkws.GroupMemberFullInfo{UserID: "erin"}})
	for name, m := range map[string]*sdkws.MsgData{"quit": quit, "kick": gapKick(t)} {
		t.Run(name, func(t *testing.T) {
			f := newPushFixture("bob")
			m.Content = []byte("broken")
			f.handle(t, m)
			require.Equal(t, []string{"bob"}, f.online.pushed)
			require.Empty(t, f.conv.maxSeq)
		})
	}
}

// KNOWN ISSUE, current behavior.
// The max seq is only a side task here (the group service sets it too) and its failure is logged as
// if the push went on. The error is still returned, so neither the members nor the kicked users
// learn about the kick until their next sync.
func TestKnownIssue_KickIsNotPushedWhenMaxSeqCannotBeSet(t *testing.T) {
	f := newPushFixture("bob", "erin", "frank")
	f.h.conversationClient = &rpcli.ConversationClient{ConversationClient: gapBrokenConv{}}
	f.handle(t, gapKick(t))
	require.Empty(t, f.online.pushed)
}

func gapDismissFixture(online ...string) (*pushFixture, *gapDismissRPC) {
	f := newPushFixture(online...)
	rpc := &gapDismissRPC{fakeGroupRPC: fakeGroupRPC{members: []string{"alice", "bob"}}}
	f.h.groupClient = &rpcli.GroupClient{GroupClient: rpc}
	f.h.config.Share.IMAdminUser.UserIDs = []string{"imAdmin"}
	return f, rpc
}

func TestPushGroup_DismissNotifiesMembersAndThenClearsThem(t *testing.T) {
	f, rpc := gapDismissFixture("bob")
	f.handle(t, gapNotification(t, constant.GroupDismissedNotification, &sdkws.GroupDismissedTips{}))
	require.Equal(t, []string{"bob"}, f.online.pushed)
	require.NotNil(t, rpc.req)
	require.Equal(t, "g1", rpc.req.GroupID)
	require.True(t, rpc.req.DeleteMember)
	require.Equal(t, "imAdmin", rpc.opUser)
}

func TestPushGroup_DismissWithBrokenContentKeepsMembers(t *testing.T) {
	f, rpc := gapDismissFixture("bob")
	m := gapNotification(t, constant.GroupDismissedNotification, &sdkws.GroupDismissedTips{})
	m.Content = []byte("broken")
	f.handle(t, m)
	require.Nil(t, rpc.req)
}

func TestWebhookBeforeOnlinePush(t *testing.T) {
	t.Run("receives the message", func(t *testing.T) {
		f := newPushFixture("bob")
		w := newGapWebhook(t, f, nil)
		m := singleMsg(nil)
		m.Content, m.SenderPlatformID, m.AtUserIDList = []byte("hi"), constant.IOSPlatformID, []string{"bob"}
		f.handle(t, m)
		req := w.requests[callbackstruct.CallbackBeforeOnlinePushCommand]
		require.Equal(t, []any{"bob", "alice"}, req["userIDList"])
		require.Equal(t, "hi", req["content"])
		require.Equal(t, "alice", req["sendID"])
		require.Equal(t, "c1", req["clientMsgID"])
		require.Equal(t, "IOS", req["platform"])
		require.Equal(t, []any{"bob"}, req["atUserIDList"])
		require.EqualValues(t, constant.SingleChatType, req["sessionType"])
		require.Contains(t, f.online.pushed, "bob")
	})
	t.Run("a rejection stops both pushes", func(t *testing.T) {
		f := newPushFixture("alice")
		newGapWebhook(t, f, map[string]string{callbackstruct.CallbackBeforeOnlinePushCommand: gapReject})
		f.handle(t, singleMsg(nil))
		require.Empty(t, f.online.pushed)
		require.Empty(t, f.offline.userIDs)
	})
}

func TestWebhookBeforeGroupOnlinePush(t *testing.T) {
	t.Run("receives the message and keeps the members", func(t *testing.T) {
		f := newPushFixture("bob")
		w := newGapWebhook(t, f, nil)
		f.handle(t, groupMsg(nil))
		req := w.requests[callbackstruct.CallbackBeforeGroupOnlinePushCommand]
		require.Equal(t, "g1", req["groupID"])
		require.EqualValues(t, 7, req["seq"])
		require.Equal(t, []string{"bob"}, f.online.pushed)
		require.ElementsMatch(t, []string{"carol", "dave"}, f.db.userIDs)
	})
	t.Run("replaces the receivers", func(t *testing.T) {
		f := newPushFixture("bob")
		newGapWebhook(t, f, map[string]string{callbackstruct.CallbackBeforeGroupOnlinePushCommand: `{"userIDList":["carol"]}`})
		f.handle(t, groupMsg(nil))
		require.Empty(t, f.online.pushed)
		require.Equal(t, []string{"carol"}, f.db.userIDs)
	})
	t.Run("a rejection stops both pushes", func(t *testing.T) {
		f := newPushFixture("bob")
		newGapWebhook(t, f, map[string]string{callbackstruct.CallbackBeforeGroupOnlinePushCommand: gapReject})
		f.handle(t, groupMsg(nil))
		require.Empty(t, f.online.pushed)
		require.Empty(t, f.db.userIDs)
	})
}

func TestWebhookBeforeOfflinePush(t *testing.T) {
	const command = callbackstruct.CallbackBeforeOfflinePushCommand
	t.Run("replaces receivers and text", func(t *testing.T) {
		reply := map[string]string{command: `{"userIDList":["zoe"],"offlinePushInfo":{"title":"T","desc":"D"}}`}
		f := newPushFixture()
		vendor := &gapVendor{}
		f.h.offlinePusher = vendor
		w := newGapWebhook(t, f, reply)
		f.handle(t, singleMsg(nil))
		require.Equal(t, []any{"bob"}, w.requests[command]["userIDList"])
		require.Equal(t, []string{"zoe"}, vendor.userIDs)
		require.Equal(t, []string{"T", "D"}, []string{vendor.title, vendor.content})

		f = newPushFixture()
		newGapWebhook(t, f, reply)
		f.handle(t, groupMsg(nil))
		require.Equal(t, []string{"zoe"}, f.db.userIDs)
	})
	t.Run("a rejection only stops the offline push", func(t *testing.T) {
		for _, m := range []*sdkws.MsgData{singleMsg(nil), groupMsg(nil)} {
			f := newPushFixture("alice")
			newGapWebhook(t, f, map[string]string{command: gapReject})
			f.handle(t, m)
			require.Empty(t, f.offline.userIDs)
			require.Empty(t, f.db.userIDs)
			require.Equal(t, []string{"alice"}, f.online.pushed)
		}
	})
}

func TestWebhook_TypingIsNeverReported(t *testing.T) {
	f := newPushFixture()
	w := newGapWebhook(t, f, nil)
	m := singleMsg(nil)
	m.ContentType = constant.Typing
	f.handle(t, m)
	m = groupMsg(nil)
	m.ContentType = constant.Typing
	f.handle(t, m)
	require.Empty(t, w.requests)
}

func TestGetContent(t *testing.T) {
	require.Equal(t, "hi", GetContent(&sdkws.MsgData{ContentType: constant.Text, Content: []byte("hi")}))
	require.Equal(t, `{"a":1}`, GetContent(gapNotification(t, constant.FriendApplicationNotification, map[string]int{"a": 1})))
	for _, edge := range []int32{constant.NotificationBegin, constant.NotificationEnd} {
		require.Equal(t, `1`, GetContent(gapNotification(t, edge, 1)))
	}
	require.Empty(t, GetContent(&sdkws.MsgData{ContentType: constant.NotificationBegin, Content: []byte("broken")}))
}

// gapGateway is one gateway node.
type gapGateway struct {
	results []*msggateway.SingleMsgToUserResults
	err     error
	got     *msggateway.OnlineBatchPushOneMsgReq
}

func (g *gapGateway) Invoke(_ context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	if method != msggateway.MsgGateway_SuperGroupOnlineBatchPushOneMsg_FullMethodName {
		return errors.New("unexpected call " + method)
	}
	g.got = args.(*msggateway.OnlineBatchPushOneMsgReq)
	if g.err != nil {
		return g.err
	}
	reply.(*msggateway.OnlineBatchPushOneMsgResp).SinglePushResult = g.results
	return nil
}

func (g *gapGateway) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("not supported")
}

type gapDiscovery struct {
	discovery.Conn
	nodes  []grpc.ClientConnInterface
	err    error
	broken string // service whose connection cannot be created
	asked  []string
}

func (d *gapDiscovery) GetConns(_ context.Context, name string, _ ...grpc.DialOption) ([]grpc.ClientConnInterface, error) {
	d.asked = append(d.asked, name)
	return d.nodes, d.err
}

func (d *gapDiscovery) GetConn(_ context.Context, name string, _ ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	if name == d.broken {
		return nil, errors.New(name + " is unavailable")
	}
	return &gapGateway{}, nil
}

func TestAllNodes_ResultsOfEveryGatewayAreMerged(t *testing.T) {
	n1 := &gapGateway{results: []*msggateway.SingleMsgToUserResults{{UserID: "bob", OnlinePush: true}}}
	n2 := &gapGateway{err: errors.New("node is restarting")}
	n3 := &gapGateway{results: []*msggateway.SingleMsgToUserResults{{UserID: "carol"}}}
	n4 := &gapGateway{} // answered, but has no result
	disc := &gapDiscovery{nodes: []grpc.ClientConnInterface{n1, n2, n3, n4}}
	conf := &Config{}
	conf.Discovery.RpcService.MessageGateway = "gateway"
	m := singleMsg(nil)

	res, err := NewDefaultAllNode(disc, conf).GetConnsAndOnlinePush(context.Background(), m, []string{"bob", "carol"})
	require.NoError(t, err, "one broken node must not stop the others")
	require.ElementsMatch(t, append(n1.results, n3.results...), res)
	require.Equal(t, []string{"gateway"}, disc.asked)
	for _, n := range []*gapGateway{n1, n2, n3, n4} {
		require.Same(t, m, n.got.MsgData)
		require.Equal(t, []string{"bob", "carol"}, n.got.PushToUserIDs)
	}
}

func TestAllNodes_NoGateway(t *testing.T) {
	res, err := NewDefaultAllNode(&gapDiscovery{}, &Config{}).GetConnsAndOnlinePush(context.Background(), singleMsg(nil), []string{"bob"})
	require.NoError(t, err)
	require.Empty(t, res)
	_, err = NewDefaultAllNode(&gapDiscovery{err: errors.New("etcd down")}, &Config{}).GetConnsAndOnlinePush(context.Background(), singleMsg(nil), []string{"bob"})
	require.Error(t, err)
}

func TestGetOnlinePushFailedUserIDs(t *testing.T) {
	d := NewDefaultAllNode(nil, &Config{})
	receivers := []string{"alice", "bob", "carol", "dave"}
	got := d.GetOnlinePushFailedUserIDs(context.Background(), singleMsg(nil), []*msggateway.SingleMsgToUserResults{
		{UserID: "alice"}, {UserID: "bob", OnlinePush: true}, {UserID: "carol"},
	}, &receivers)
	require.ElementsMatch(t, []string{"carol", "dave"}, got, "neither reached members nor the sender; dave has no result at all")

	none := []string{}
	require.Empty(t, d.GetOnlinePushFailedUserIDs(context.Background(), singleMsg(nil), nil, &none))
}

func TestEmptyOnlinePusher_PushesNothing(t *testing.T) {
	p := newEmptyOnlinePusher()
	res, err := p.GetConnsAndOnlinePush(context.Background(), singleMsg(nil), []string{"bob"})
	require.NoError(t, err)
	require.Empty(t, res)
	require.Empty(t, p.GetOnlinePushFailedUserIDs(context.Background(), singleMsg(nil), nil, &[]string{"bob"}))
}

func TestNewOnlinePusher_NeedsAKnownDiscovery(t *testing.T) {
	conf := &Config{}
	conf.Discovery.Enable = config.ETCD
	p, err := NewOnlinePusher(&gapDiscovery{}, conf)
	require.NoError(t, err)
	require.IsType(t, &DefaultAllNode{}, p)
	conf.Discovery.Enable = "zookeeper"
	_, err = NewOnlinePusher(&gapDiscovery{}, conf)
	require.ErrorContains(t, err, "unsupported discovery type zookeeper")
}

func TestNewConsumerHandler_FailsWhenAServiceIsUnavailable(t *testing.T) {
	conf := &Config{}
	conf.Discovery.RpcService.User = "user"
	conf.Discovery.RpcService.Group = "group"
	conf.Discovery.RpcService.Msg = "msg"
	conf.Discovery.RpcService.Conversation = "conversation"
	for _, name := range []string{"user", "group", "msg", "conversation"} {
		_, err := NewConsumerHandler(context.Background(), conf, nil, nil, nil, &gapDiscovery{broken: name})
		require.ErrorContains(t, err, name+" is unavailable")
	}
}

type gapTokenDB struct {
	controller.PushDatabase
	userID     string
	platformID int
	err        error
}

func (d *gapTokenDB) DelFcmToken(_ context.Context, userID string, platformID int) error {
	d.userID, d.platformID = userID, platformID
	return d.err
}

func TestDelUserPushToken(t *testing.T) {
	ctx := mcontext.WithOpUserIDContext(context.Background(), "alice")
	req := &pbpush.DelUserPushTokenReq{UserID: "alice", PlatformID: constant.IOSPlatformID}
	db := &gapTokenDB{}
	_, err := pushServer{database: db}.DelUserPushToken(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "alice", db.userID)
	require.Equal(t, constant.IOSPlatformID, db.platformID)

	db.err = errors.New("redis down")
	_, err = pushServer{database: db}.DelUserPushToken(ctx, req)
	require.ErrorIs(t, err, db.err)
}

// KNOWN ISSUE, current behavior.
// Only the owner or an admin may remove a push token. The gateway forwards the logout request as
// the client wrote it and the caller is not checked here either, so any logged-in user can switch
// off the offline push of any other user.
func TestKnownIssue_AnyUserCanDeleteAnotherUsersPushToken(t *testing.T) {
	db := &gapTokenDB{}
	ctx := mcontext.WithOpUserIDContext(context.Background(), "mallory")
	_, err := pushServer{database: db}.DelUserPushToken(ctx, &pbpush.DelUserPushTokenReq{UserID: "alice", PlatformID: constant.IOSPlatformID})
	require.NoError(t, err)
	require.Equal(t, "alice", db.userID)
}

// KNOWN ISSUE, current behavior.
// An @ message without a custom title should be announced as "[@TEXT]". The title and the text are
// empty, so the phone shows a blank notification or none at all.
func TestKnownIssue_AtMessageHasAnEmptyOfflinePush(t *testing.T) {
	m := singleMsg(nil)
	m.ContentType, m.Content = constant.AtText, []byte(`{"text":"@bob hi","atUserList":["bob"]}`)
	vendor := &gapVendor{}
	f := newPushFixture()
	f.h.offlinePusher = vendor
	f.handle(t, m)
	require.Equal(t, 1, vendor.calls)
	require.Empty(t, vendor.title+vendor.content)

	vendor = &gapVendor{}
	gapHandleOffline(t, vendor, m, []string{"bob"})
	require.Equal(t, 1, vendor.calls)
	require.Empty(t, vendor.title+vendor.content)
}

// KNOWN ISSUE, current behavior.
// A message to oneself that was delivered online must not trigger a vendor push. The result of the
// sender is skipped, so the sender's phone always gets one.
func TestKnownIssue_MessageToSelfIsAlsoPushedOffline(t *testing.T) {
	f := newPushFixture("alice")
	m := singleMsg(nil)
	m.RecvID = "alice"
	f.handle(t, m)
	require.Equal(t, []string{"alice"}, f.online.pushed)
	require.Equal(t, []string{"alice"}, f.offline.userIDs)
}

// KNOWN ISSUE, current behavior.
// When the beforeGroupOnlinePush webhook names the receivers, a dismissed group must still be
// cleaned up. The cleanup is skipped and the members stay in the group.
func TestKnownIssue_WebhookReceiversSkipTheDismissCleanup(t *testing.T) {
	f, rpc := gapDismissFixture("bob")
	newGapWebhook(t, f, map[string]string{callbackstruct.CallbackBeforeGroupOnlinePushCommand: `{"userIDList":["alice","bob"]}`})
	f.handle(t, gapNotification(t, constant.GroupDismissedNotification, &sdkws.GroupDismissedTips{}))
	require.Equal(t, []string{"bob"}, f.online.pushed)
	require.Nil(t, rpc.req)
}

// KNOWN ISSUE, current behavior.
// An empty queue entry must be skipped like any other broken entry. It panics, and nothing in the
// consumer recovers, so the push service stops.
func TestKnownIssue_EmptyQueueMessagePanics(t *testing.T) {
	f := newPushFixture("bob")
	require.Panics(t, func() { f.h.HandleMs2PsChat(context.Background(), nil) })
}

// KNOWN ISSUE, current behavior.
// config/webhooks.yml sets "failedContinue: true": messages must still be pushed while the webhook
// service is down. The option is not read, so nobody gets a push.
func TestKnownIssue_NoPushWhileTheWebhookServiceIsDown(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	f := newPushFixture("bob")
	f.h.webhookClient = webhook.NewWebhookClient(srv.URL)
	f.h.config.WebhooksConfig.BeforeOnlinePush = config.BeforeConfig{Enable: true, Timeout: 1, FailedContinue: true}
	f.handle(t, singleMsg(nil))
	require.Empty(t, f.online.pushed)
	require.Empty(t, f.offline.userIDs)
}
