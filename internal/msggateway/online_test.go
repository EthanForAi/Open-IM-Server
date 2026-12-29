package msggateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	cbapi "github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq/memamq"
)

type gwUserRPC struct {
	pbuser.UserClient
	reqs chan *pbuser.SetUserOnlineStatusReq
	err  error
}

func (f *gwUserRPC) SetUserOnlineStatus(_ context.Context, in *pbuser.SetUserOnlineStatusReq, _ ...grpc.CallOption) (*pbuser.SetUserOnlineStatusResp, error) {
	f.reqs <- in
	return &pbuser.SetUserOnlineStatusResp{}, f.err
}

type gwHook struct {
	command string
	body    map[string]any
}

// newGwWebhook makes the gateway report to a local HTTP server.
func newGwWebhook(t *testing.T, ws *WsServer) <-chan gwHook {
	t.Helper()
	hooks := make(chan gwHook, 1000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := gwHook{command: r.URL.Path[1:]}
		_ = json.NewDecoder(r.Body).Decode(&h.body)
		hooks <- h
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)
	ws.webhookClient = webhook.NewWebhookClient(srv.URL, memamq.NewMemoryQueue(1, 100)) // one worker keeps the order
	on := config.AfterConfig{Enable: true, Timeout: 5}
	ws.msgGatewayConfig.WebhooksConfig = config.Webhooks{AfterUserOnline: on, AfterUserOffline: on, AfterUserKickOff: on}
	return hooks
}

func nextGw[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(gwWait):
		t.Fatal("nothing arrived")
		panic("unreachable")
	}
}

func TestChangeOnlineStatus_ReportsInOrderAndCallsBack(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	hooks := newGwWebhook(t, ws)
	rpc := &gwUserRPC{reqs: make(chan *pbuser.SetUserOnlineStatusReq, 10), err: errGwDownstream}
	ws.userClient = &rpcli.UserClient{UserClient: rpc}
	c, _ := loginGw(ws, "alice", constant.IOSPlatformID, "t")
	c.IsBackground = true
	ws.clients.DeleteClients("alice", []*Client{c})
	go ws.ChangeOnlineStatus(0) // values below 1 mean one worker

	// The changes of a second are merged into one request, in order.
	req := nextGw(t, rpc.reqs)
	require.Len(t, req.Status, 2)
	assert.Equal(t, []int32{1}, req.Status[0].Online)
	assert.Empty(t, req.Status[0].Offline)
	assert.Empty(t, req.Status[1].Online)
	assert.Equal(t, []int32{1}, req.Status[1].Offline)

	// The business callbacks run even though the user service failed.
	got := map[string]map[string]any{}
	for range 2 {
		h := nextGw(t, hooks)
		got[h.command] = h.body
	}
	for _, cmd := range []string{cbapi.CallbackAfterUserOnlineCommand, cbapi.CallbackAfterUserOfflineCommand} {
		require.Contains(t, got, cmd)
		assert.Equal(t, "alice", got[cmd]["userID"])
		assert.EqualValues(t, 1, got[cmd]["platformID"])
		assert.Equal(t, "IOS", got[cmd]["platform"])
		assert.NotZero(t, got[cmd]["seq"])
	}
}

func TestChangeOnlineStatus_AtMost100PerRequest(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	rpc := &gwUserRPC{reqs: make(chan *pbuser.SetUserOnlineStatusReq, 10)}
	ws.userClient = &rpcli.UserClient{UserClient: rpc}
	var want, got []string
	for i := range 101 {
		want = append(want, fmt.Sprint("u", i))
		c, _ := newGwClient(ws, fmt.Sprint("u", i), 1, "t")
		ws.clients.Set(c.UserID, c)
	}
	go ws.ChangeOnlineStatus(1)
	// Usually 100 and 1. A tick of the merge timer may split them differently.
	for len(got) < len(want) {
		status := nextGw(t, rpc.reqs).Status
		assert.LessOrEqual(t, len(status), 100)
		for _, s := range status {
			got = append(got, s.UserID)
		}
	}
	assert.Equal(t, want, got, "each change once, in order")
}

// A state change carries all platforms of the user, but only the connection that changed is reported to the business
// server, with its connection ID. Reporting the same state again is not a login.
func TestChangeOnlineStatus_CallbacksOnlyForTheChangedConnection(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	hooks := newGwWebhook(t, ws)
	rpc := &gwUserRPC{reqs: make(chan *pbuser.SetUserOnlineStatusReq, 10)}
	ws.userClient = &rpcli.UserClient{UserClient: rpc}
	web, _ := loginGw(ws, "alice", constant.WebPlatformID, "w")
	gwStates(ws.clients) // the web login was reported long ago
	require.True(t, ws.clients.RecvSubChange("alice", nil))
	ios, _ := loginGw(ws, "alice", constant.IOSPlatformID, "i")
	ws.clients.DeleteClients("alice", []*Client{web})
	go ws.ChangeOnlineStatus(1)

	status := nextGw(t, rpc.reqs).Status
	require.Len(t, status, 3)
	assert.Equal(t, []int32{5}, status[0].Online)
	assert.Equal(t, []int32{5, 1}, status[1].Online, "the user service still gets all platforms")
	assert.Equal(t, []int32{1}, status[2].Online)
	assert.Equal(t, []int32{5}, status[2].Offline)

	h := nextGw(t, hooks)
	assert.Equal(t, cbapi.CallbackAfterUserOnlineCommand, h.command)
	assert.Equal(t, "IOS", h.body["platform"])
	assert.Equal(t, ios.ctx.GetConnID(), h.body["connID"])
	h = nextGw(t, hooks)
	assert.Equal(t, cbapi.CallbackAfterUserOfflineCommand, h.command)
	assert.Equal(t, "Web", h.body["platform"])
	assert.Equal(t, web.ctx.GetConnID(), h.body["connID"])
	assert.Empty(t, hooks)
}

func TestWebhook_KickOffPayload(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	hooks := newGwWebhook(t, ws)
	ctx := mcontext.SetOperationID(context.Background(), "op")
	ws.webhookAfterUserKickOff(ctx, &ws.msgGatewayConfig.WebhooksConfig.AfterUserKickOff, "alice", constant.WebPlatformID)
	h := nextGw(t, hooks)
	assert.Equal(t, cbapi.CallbackAfterUserKickOffCommand, h.command)
	assert.Equal(t, "alice", h.body["userID"])
	assert.Equal(t, "Web", h.body["platform"])
	assert.Equal(t, "op", h.body["operationID"])

	ws.webhookAfterUserKickOff(ctx, &config.AfterConfig{}, "alice", constant.WebPlatformID)
	assert.Empty(t, hooks, "a disabled callback is not sent")
}

func TestKickOffCallback_SentForEveryKickedConnection(t *testing.T) {
	ws, _ := newGwWsServer(constant.AllLoginButSameTermKick)
	hooks := newGwWebhook(t, ws)
	_, old := loginGw(ws, "alice", constant.IOSPlatformID, "1")
	c, conn := loginGw(ws, "alice", constant.IOSPlatformID, "2")
	require.True(t, old.isClosed())
	h := nextGw(t, hooks)
	assert.Equal(t, cbapi.CallbackAfterUserKickOffCommand, h.command)
	assert.Equal(t, "alice", h.body["userID"])
	assert.Equal(t, "IOS", h.body["platform"])
	assert.Equal(t, "op-1", h.body["operationID"])

	require.NoError(t, ws.KickUserConn(c))
	require.True(t, conn.isClosed())
	assert.Equal(t, "op-2", nextGw(t, hooks).body["operationID"])

	// A client that leaves by itself was not kicked.
	c, _ = loginGw(ws, "bob", constant.IOSPlatformID, "3")
	c.close()
	drainGwUnregister(ws)
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, hooks)
}
