package msggateway

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/msggateway"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq/memamq"
)

func gwAdminCtx(userID string) context.Context {
	return authverify.WithIMAdminUserIDs(mcontext.SetOpUserID(context.Background(), userID), []string{"admin"})
}

var gwMsg = &sdkws.MsgData{SendID: "bob", RecvID: "alice", SessionType: constant.SingleChatType, Seq: 3}

func TestGetUsersOnlineStatus_AdminSeesEveryConnection(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	hub := newGwHub(ws)
	ios, _ := loginGw(ws, "alice", constant.IOSPlatformID, "t1")
	ios.IsBackground = true
	web, _ := loginGw(ws, "alice", constant.WebPlatformID, "t2")

	resp, err := hub.GetUsersOnlineStatus(gwAdminCtx("admin"), &msggateway.GetUsersOnlineStatusReq{UserIDs: []string{"alice", "offline"}})
	require.NoError(t, err)
	assert.True(t, proto.Equal(&msggateway.GetUsersOnlineStatusResp{SuccessResult: []*msggateway.GetUsersOnlineStatusResp_SuccessResult{{
		UserID: "alice", Status: constant.Online,
		DetailPlatformStatus: []*msggateway.GetUsersOnlineStatusResp_SuccessDetail{
			{PlatformID: 1, ConnID: ios.ctx.ConnID, Token: "t1", IsBackground: true},
			{PlatformID: 5, ConnID: web.ctx.ConnID, Token: "t2"},
		},
	}}}, resp), "%v", resp)

	resp, err = hub.GetUsersOnlineStatus(gwAdminCtx("admin"), &msggateway.GetUsersOnlineStatusReq{})
	require.NoError(t, err)
	assert.Empty(t, resp.SuccessResult)
}

func TestGetUsersOnlineStatus_OthersAreRefused(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	loginGw(ws, "alice", constant.IOSPlatformID, "t1")
	for _, op := range []string{"alice", "bob", ""} {
		resp, err := newGwHub(ws).GetUsersOnlineStatus(gwAdminCtx(op), &msggateway.GetUsersOnlineStatusReq{UserIDs: []string{"alice"}})
		assert.True(t, errs.ErrNoPermission.Is(err), op)
		assert.Nil(t, resp, "the answer contains login tokens")
	}
}

func TestPushToUser_ResultPerDevice(t *testing.T) {
	for _, tc := range []struct {
		name       string
		platform   int
		background bool
		writeErr   error
		code       int64
		online     bool // counts as delivered to a phone, so no offline push
		written    int
	}{
		{"ios", constant.IOSPlatformID, false, nil, 0, true, 1},
		{"ios in background", constant.IOSPlatformID, true, nil, servererrs.IOSBackgroundPushErr, false, 0},
		{"android in background", constant.AndroidPlatformID, true, nil, 0, true, 1},
		{"web", constant.WebPlatformID, false, nil, 0, false, 1},
		{"write failed", constant.AndroidPlatformID, false, errGwDownstream, servererrs.PushMsgErr, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ws, _ := newGwWsServer(constant.DefalutNotKick)
			c, conn := loginGw(ws, "alice", tc.platform, "t")
			c.IsBackground, conn.writeErr = tc.background, tc.writeErr
			res := newGwHub(ws).pushToUser(context.Background(), "alice", gwMsg)
			assert.True(t, proto.Equal(&msggateway.SingleMsgToUserResults{UserID: "alice", OnlinePush: tc.online,
				Resp: []*msggateway.SingleMsgToUserPlatform{{RecvPlatFormID: int32(tc.platform), ResultCode: tc.code}}}, res), "%v", res)
			assert.Len(t, conn.written, tc.written)
		})
	}
}

// KNOWN ISSUE, current behavior. writeBinaryMsg returns nil for a connection that is already closed. Between the
// close and the unregistration the message counts as delivered to the phone, so no offline push follows. It should
// return ErrConnClosed. The message itself is not lost, the client pulls it when it connects again.
func TestKnownIssue_PushToClosedConnectionCountsAsDelivered(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	c, conn := loginGw(ws, "alice", constant.IOSPlatformID, "t")
	c.close() // the unregistration is still queued
	res := newGwHub(ws).pushToUser(context.Background(), "alice", gwMsg)
	assert.Empty(t, conn.written)
	assert.True(t, res.OnlinePush, "should be false")
	assert.Zero(t, res.Resp[0].ResultCode)
}

func TestBatchPush_OneResultPerUser(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	hub := newGwHub(ws)
	_, phone := loginGw(ws, "alice", constant.IOSPlatformID, "1")
	_, web := loginGw(ws, "alice", constant.WebPlatformID, "2")
	loginGw(ws, "bob", constant.WebPlatformID, "3")

	resp, err := hub.SuperGroupOnlineBatchPushOneMsg(context.Background(),
		&msggateway.OnlineBatchPushOneMsgReq{MsgData: gwMsg, PushToUserIDs: []string{"alice", "bob", "offline"}})
	require.NoError(t, err)
	got := map[string]*msggateway.SingleMsgToUserResults{}
	for _, r := range resp.SinglePushResult {
		got[r.UserID] = r
	}
	require.Len(t, resp.SinglePushResult, 3)
	assert.True(t, got["alice"].OnlinePush)
	assert.Len(t, got["alice"].Resp, 2)
	assert.False(t, got["bob"].OnlinePush)
	assert.False(t, got["offline"].OnlinePush)
	assert.Empty(t, got["offline"].Resp)
	assert.Len(t, phone.written, 1)
	assert.Len(t, web.written, 1)

	resp, err = hub.SuperGroupOnlineBatchPushOneMsg(context.Background(), &msggateway.OnlineBatchPushOneMsgReq{MsgData: gwMsg})
	require.NoError(t, err)
	assert.Empty(t, resp.SinglePushResult)
}

// blockingGwServer holds every push until release is closed.
type blockingGwServer struct {
	LongConnServer
	entered chan string
	release chan struct{}
}

func (b *blockingGwServer) GetUserAllCons(userID string) ([]*Client, bool) {
	b.entered <- userID
	<-b.release
	return nil, false
}

func TestBatchPush_CancelledRequestReportsEveryUserOnce(t *testing.T) {
	users := []string{"a", "b", "c"}
	srv := &blockingGwServer{entered: make(chan string, len(users)), release: make(chan struct{})}
	hub := newGwHub(srv)
	hub.queue = memamq.NewMemoryQueue(len(users), 16)
	defer close(srv.release)
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan *msggateway.OnlineBatchPushOneMsgResp, 1)
	go func() {
		resp, err := hub.SuperGroupOnlineBatchPushOneMsg(ctx, &msggateway.OnlineBatchPushOneMsgReq{MsgData: gwMsg, PushToUserIDs: users})
		assert.NoError(t, err)
		ch <- resp
	}()
	for range users {
		nextGw(t, srv.entered)
	}
	cancel()
	ids := []string{}
	for _, r := range nextGw(t, ch).SinglePushResult {
		ids = append(ids, r.UserID)
		assert.False(t, r.OnlinePush, "not delivered, so the offline push must run")
	}
	assert.ElementsMatch(t, users, ids)
}

// KNOWN ISSUE, current behavior. If the last pending user cannot be queued (the queue is full until the request
// expires, or it is stopped), the result channel is closed before that user's result is sent, which panics. The
// push service then gets an error instead of the results of the users that were served. Send first, then close.
func TestKnownIssue_BatchPushPanicsWhenTheQueueRefuses(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	hub := newGwHub(ws)
	hub.queue.Stop()
	assert.PanicsWithError(t, "send on closed channel", func() {
		_, _ = hub.SuperGroupOnlineBatchPushOneMsg(context.Background(),
			&msggateway.OnlineBatchPushOneMsgReq{MsgData: gwMsg, PushToUserIDs: []string{"alice"}})
	})
}

func TestKickUserOffline_OnlyTheRequestedPlatform(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	hub := newGwHub(ws)
	_, ios1 := loginGw(ws, "alice", constant.IOSPlatformID, "1")
	_, ios2 := loginGw(ws, "alice", constant.IOSPlatformID, "2")
	_, web := loginGw(ws, "alice", constant.WebPlatformID, "3")
	_, broken := loginGw(ws, "bob", constant.IOSPlatformID, "4")
	broken.writeErr = errGwDownstream

	_, err := hub.KickUserOffline(context.Background(), &msggateway.KickUserOfflineReq{
		PlatformID: constant.IOSPlatformID, KickUserIDList: []string{"offline", "bob", "alice"}})
	require.NoError(t, err)
	drainGwUnregister(ws)
	assert.True(t, ios1.isClosed() && ios2.isClosed() && broken.isClosed(), "a failed notice does not stop the rest")
	assert.False(t, web.isClosed())
	clients, _ := ws.GetUserAllCons("alice")
	assert.Equal(t, []string{"3"}, gwTokens(clients))
	assert.EqualValues(t, 1, ws.onlineUserConnNum.Load())
}

func TestMultiTerminalLoginCheck_LoginOnAnotherNodeKicksHere(t *testing.T) {
	ws, auth := newGwWsServer(constant.AllLoginButSameTermKick)
	hub := newGwHub(ws)
	_, ios := loginGw(ws, "alice", constant.IOSPlatformID, "old")
	_, web := loginGw(ws, "alice", constant.WebPlatformID, "web")
	check := func(user, token string) {
		_, err := hub.MultiTerminalLoginCheck(mcontext.SetOperationID(context.Background(), "op"),
			&msggateway.MultiTerminalLoginCheckReq{UserID: user, PlatformID: constant.IOSPlatformID, Token: token})
		require.NoError(t, err)
		select {
		case k := <-ws.kickHandlerChan:
			ws.multiTerminalLoginChecker(k.clientOK, k.oldClients, k.newClient)
			drainGwUnregister(ws)
		default:
		}
	}
	check("nobody", "x")
	assert.Empty(t, auth.invalidated)
	check("alice", "old")
	assert.False(t, ios.isClosed(), "the same token moved to another node")
	check("alice", "new")
	assert.True(t, ios.isClosed())
	assert.False(t, web.isClosed())
	last := auth.invalidated[len(auth.invalidated)-1]
	assert.Equal(t, "new", last.PreservedToken)
	assert.Equal(t, "alice", last.UserID)
	clients, _ := ws.GetUserAllCons("alice")
	assert.Equal(t, []string{"web"}, gwTokens(clients), "the remote client is not added to this node")
}

func TestNewServer_InitServer(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	ready := 0
	cfg := &Config{}
	cfg.Discovery.RpcService.User = "user"
	s := NewServer(nil, cfg, func(srv *Server) error {
		ready++
		assert.NotNil(t, srv.userClient)
		return errGwDownstream
	})
	defer s.queue.Stop()
	s.SetLongConnServer(ws)
	assert.Equal(t, map[int]struct{}{constant.IOSPlatformID: {}, constant.AndroidPlatformID: {}}, s.pushTerminal)

	reg := grpc.NewServer()
	assert.ErrorIs(t, s.InitServer(context.Background(), cfg, &gwDiscovery{}, reg), errGwDownstream)
	assert.Equal(t, 1, ready)
	assert.Contains(t, reg.GetServiceInfo(), msggateway.MsgGateway_ServiceDesc.ServiceName)

	assert.ErrorIs(t, s.InitServer(context.Background(), cfg, &gwDiscovery{err: errGwDownstream}, grpc.NewServer()), errGwDownstream)
	assert.Equal(t, 1, ready)
}
