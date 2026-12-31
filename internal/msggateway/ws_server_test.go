package msggateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	pbAuth "github.com/openimsdk/protocol/auth"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/msggateway"
	"github.com/openimsdk/tools/discovery"
)

type gwHandshake struct {
	conn *websocket.Conn
	body string
	err  error
}

// newGwHTTP serves the handshake endpoint. Token "tok-<user>-<platform>" is valid for that identity.
func newGwHTTP(t *testing.T, opts ...Option) (*WsServer, *gwAuthRPC, func(q url.Values) gwHandshake) {
	t.Helper()
	ws, auth := newGwWsServer(constant.DefalutNotKick, opts...)
	auth.parse = func(token string) (*pbAuth.ParseTokenResp, error) {
		if token == "expired" {
			return nil, servererrs.ErrTokenExpired.Wrap()
		}
		return &pbAuth.ParseTokenResp{UserID: "alice", PlatformID: constant.WebPlatformID}, nil
	}
	srv := httptest.NewServer(http.HandlerFunc(ws.wsHandler))
	t.Cleanup(srv.Close)
	return ws, auth, func(q url.Values) gwHandshake {
		conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/?"+q.Encode(), nil)
		h := gwHandshake{conn: conn, err: err}
		if err != nil && resp != nil {
			b, _ := io.ReadAll(resp.Body)
			h.body = string(b)
		}
		if conn != nil {
			t.Cleanup(func() { _ = conn.Close() })
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(gwWait)))
		}
		return h
	}
}

func webQuery(token string) url.Values {
	return url.Values{"token": {token}, "sendID": {"alice"}, "platformID": {"5"}, "operationID": {"op"},
		"sdkType": {"js"}, "isBackground": {"false"}}
}

func gwRegistered(t *testing.T, ws *WsServer) *Client {
	t.Helper()
	select {
	case c := <-ws.registerChan:
		return c
	case <-time.After(gwWait):
		t.Fatal("client was not registered")
		return nil
	}
}

func TestHandshake_SuccessThenRequestAndDisconnect(t *testing.T) {
	ws, auth, dial := newGwHTTP(t)
	ws.MessageHandler = &gwHandler{resp: []byte("ok")}
	h := dial(webQuery("good"))
	require.NoError(t, h.err)
	c := gwRegistered(t, ws)
	assert.Equal(t, "alice", c.UserID)
	assert.Equal(t, constant.WebPlatformID, c.PlatformID)
	assert.Equal(t, []string{"good"}, auth.parsed)
	ws.registerClient(c)

	b, _ := json.Marshal(gwReq(WSGetNewestSeq))
	require.NoError(t, h.conn.WriteMessage(websocket.BinaryMessage, b))
	_, b, err := h.conn.ReadMessage()
	require.NoError(t, err)
	var resp Resp
	require.NoError(t, json.Unmarshal(b, &resp))
	assert.Equal(t, Resp{ReqIdentifier: WSGetNewestSeq, MsgIncr: "inc1", OperationID: "op9", Data: []byte("ok")}, resp)

	require.NoError(t, h.conn.Close())
	select {
	case gone := <-ws.unregisterChan:
		assert.Same(t, c, gone)
		ws.unregisterClient(gone)
	case <-time.After(gwWait):
		t.Fatal("disconnect was not noticed")
	}
	_, ok := ws.GetUserAllCons("alice")
	assert.False(t, ok)
	assert.Zero(t, ws.onlineUserConnNum.Load())
	assert.Zero(t, ws.onlineUserNum.Load())
}

func TestHandshake_FirstResponseForBrowsers(t *testing.T) {
	ws, _, dial := newGwHTTP(t)
	q := webQuery("good")
	q.Set("isMsgResp", "true")
	h := dial(q)
	require.NoError(t, h.err)
	typ, b, err := h.conn.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, websocket.TextMessage, typ)
	assert.JSONEq(t, `{"errCode":0,"errMsg":"","errDlt":""}`, string(b))
	gwRegistered(t, ws)
}

func TestHandshake_Rejections(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  map[string]string
		code string
		rpc  bool
	}{
		{"no token", map[string]string{"token": ""}, `"errCode":1602`, false},
		{"unknown platform", map[string]string{"platformID": "99"}, `"errCode":1602`, false},
		{"expired token", map[string]string{"token": "expired"}, `"errCode":1501`, true},
		{"token of another user", map[string]string{"sendID": "bob"}, `"errCode":1502`, true},
		{"token of another platform", map[string]string{"platformID": "1"}, `"errCode":1502`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ws, auth, dial := newGwHTTP(t)
			q := webQuery("good")
			for k, v := range tc.set {
				q.Set(k, v)
			}
			h := dial(q)
			require.Error(t, h.err)
			assert.Contains(t, h.body, tc.code)
			assert.Equal(t, tc.rpc, len(auth.parsed) == 1, "the auth service is asked only when the arguments are complete")
			assert.Empty(t, ws.registerChan)
		})
	}
}

func TestHandshake_TokenErrorIsSentOverTheSocketWhenAsked(t *testing.T) {
	ws, _, dial := newGwHTTP(t)
	q := webQuery("expired")
	q.Set("isMsgResp", "true")
	h := dial(q)
	require.NoError(t, h.err, "the upgrade succeeds so that a browser can read the reason")
	_, b, err := h.conn.ReadMessage()
	require.NoError(t, err)
	assert.Contains(t, string(b), `"errCode":1501`)
	_, _, err = h.conn.ReadMessage()
	assert.Error(t, err, "then the connection is closed")
	assert.Empty(t, ws.registerChan)
}

func TestHandshake_NotAWebSocketRequest(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	ws.authClient.AuthClient.(*gwAuthRPC).parse = func(string) (*pbAuth.ParseTokenResp, error) {
		return &pbAuth.ParseTokenResp{UserID: "alice", PlatformID: 5}, nil
	}
	rec := httptest.NewRecorder()
	ws.wsHandler(rec, httptest.NewRequest(http.MethodGet, "/?"+webQuery("good").Encode(), nil))
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Empty(t, ws.registerChan)
}

func TestHandshake_ConnectionLimitBoundary(t *testing.T) {
	ws, auth, dial := newGwHTTP(t, WithMaxConnNum(2))
	ws.onlineUserConnNum.Store(1)
	require.NoError(t, dial(webQuery("good")).err)
	ws.registerClient(gwRegistered(t, ws))

	h := dial(webQuery("good"))
	require.Error(t, h.err)
	assert.Contains(t, h.body, `"errCode":1601`)
	assert.Len(t, auth.parsed, 1, "no work is done for a rejected connection")
}

// A browser cannot read the HTTP answer of a failed upgrade, therefore isMsgResp asks for the error over the socket.
func TestHandshake_LimitAndArgumentErrorsAreSentOverTheSocketWhenAsked(t *testing.T) {
	expect := func(h gwHandshake, code string) {
		t.Helper()
		require.NoError(t, h.err)
		_, b, err := h.conn.ReadMessage()
		require.NoError(t, err)
		assert.Contains(t, string(b), code)
		_, _, err = h.conn.ReadMessage()
		assert.Error(t, err, "then the connection is closed")
	}
	ws, _, dial := newGwHTTP(t, WithMaxConnNum(0))
	q := webQuery("good")
	q.Set("isMsgResp", "true")
	expect(dial(q), `"errCode":1601`)
	assert.Empty(t, ws.registerChan)

	ws, _, dial = newGwHTTP(t)
	q.Set("sdkType", "java")
	expect(dial(q), `"errCode":1602`)
	q = webQuery("good")
	q.Set("isMsgResp", "true")
	q.Set("platformID", "web")
	expect(dial(q), `"errCode":1602`)
	assert.Empty(t, ws.registerChan)
}

func paddedGwFrame(size int) []byte {
	b, _ := json.Marshal(gwReq(WSSendMsg))
	return append(b, bytes.Repeat([]byte(" "), size-len(b))...)
}

func TestHandshake_FrameSizeLimit(t *testing.T) {
	_, _, dial := newGwHTTP(t)
	h := dial(webQuery("good"))
	require.NoError(t, h.err)
	require.NoError(t, h.conn.WriteMessage(websocket.BinaryMessage, paddedGwFrame(maxMessageSize)))
	_, _, err := h.conn.ReadMessage()
	require.NoError(t, err, "exactly the limit")
	_ = h.conn.WriteMessage(websocket.BinaryMessage, paddedGwFrame(maxMessageSize+1))
	_, _, err = h.conn.ReadMessage()
	assert.Error(t, err, "one byte more closes the connection")
}

// KNOWN ISSUE, current behavior. longConnSvr.websocketMaxMsgLen (4096 by default) is read from the config file and
// passed as an option, but nothing uses it: the limit is always the constant maxMessageSize.
func TestKnownIssue_ConfiguredMessageLengthIsIgnored(t *testing.T) {
	_, _, dial := newGwHTTP(t, WithMessageMaxMsgLength(4096))
	h := dial(webQuery("good"))
	require.NoError(t, h.err)
	require.NoError(t, h.conn.WriteMessage(websocket.BinaryMessage, paddedGwFrame(5000)))
	_, _, err := h.conn.ReadMessage()
	assert.NoError(t, err, "should be closed: the frame is longer than the configured 4096")
}

func TestNewWsServer_Options(t *testing.T) {
	ws := NewWsServer(&Config{}, WithPort(1), WithMaxConnNum(2), WithHandshakeTimeout(3), WithWriteBufferSize(4))
	assert.Equal(t, 1, ws.port)
	assert.EqualValues(t, 2, ws.wsMaxConnNum)
	assert.EqualValues(t, 3, ws.handshakeTimeout)
	assert.EqualValues(t, 3, ws.websocket.HandshakeTimeout)
	assert.Equal(t, 4, ws.writeBufferSize)
	assert.True(t, ws.websocket.CheckOrigin(nil), "any origin may connect")
}

// TestMultiLogin_Policies logs in the existing devices, then a new one, and checks who is left.
func TestMultiLogin_Policies(t *testing.T) {
	type dev struct {
		platform int
		token    string
	}
	ios, ios2 := dev{constant.IOSPlatformID, "ios"}, dev{constant.IOSPlatformID, "ios2"}
	android := dev{constant.AndroidPlatformID, "android"}
	win, win2, mac := dev{constant.WindowsPlatformID, "win"}, dev{constant.WindowsPlatformID, "win2"}, dev{constant.OSXPlatformID, "mac"}
	web, web2 := dev{constant.WebPlatformID, "web"}, dev{constant.WebPlatformID, "web2"}
	ipad := dev{constant.IPadPlatformID, "ipad"}
	for _, tc := range []struct {
		name     string
		policy   int
		existing []dev
		login    dev
		left     []string
		// invalidate: InvalidateToken is called; kicked: tokens passed to KickTokens.
		invalidate bool
		kicked     []string
	}{
		{"no kick, same platform", constant.DefalutNotKick, []dev{ios}, ios2, []string{"ios", "ios2"}, false, nil},
		{"same platform kicked", constant.AllLoginButSameTermKick, []dev{ios, web}, ios2, []string{"web", "ios2"}, true, nil},
		{"other platforms stay", constant.AllLoginButSameTermKick, []dev{ios}, android, []string{"ios", "android"}, false, nil},
		{"same platform, reconnect with the same token", constant.AllLoginButSameTermKick, []dev{ios}, ios, []string{"ios", "ios"}, true, nil},
		{"same class kicked, mobile", constant.AllLoginButSameClassKick, []dev{ios, web, win}, android, []string{"web", "win", "android"}, false, []string{"ios"}},
		{"same class kicked, pc", constant.AllLoginButSameClassKick, []dev{win, ios}, mac, []string{"ios", "mac"}, false, []string{"win"}},
		{"same class, reconnect", constant.AllLoginButSameClassKick, []dev{ios}, ios, []string{"ios", "ios"}, false, nil},
		{"pc plus one: phone replaces web and pad", constant.PCAndOther, []dev{win, web, ipad}, ios, []string{"win", "ios"}, true, nil},
		{"pc plus one: pc never kicks", constant.PCAndOther, []dev{win, ios}, win2, []string{"win", "ios", "win2"}, false, nil},
		{"pc plus one: web replaces web", constant.PCAndOther, []dev{web}, web2, []string{"web2"}, true, nil},
		{"pc plus one: reconnect", constant.PCAndOther, []dev{ios}, ios, []string{"ios", "ios"}, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ws, auth := newGwWsServer(constant.DefalutNotKick)
			before := map[*Client]*gwConn{}
			for _, d := range tc.existing {
				c, conn := loginGw(ws, "alice", d.platform, d.token)
				before[c] = conn
			}
			bob, bobConn := loginGw(ws, "bob", tc.login.platform, "bob")
			ws.msgGatewayConfig.Share.MultiLogin.Policy = tc.policy
			loginGw(ws, "alice", tc.login.platform, tc.login.token)

			clients, _ := ws.GetUserAllCons("alice")
			assert.ElementsMatch(t, tc.left, gwTokens(clients))
			stays := map[*Client]bool{}
			for _, c := range clients {
				stays[c] = true
			}
			for c, conn := range before {
				resp := gwResponses(t, c, conn)
				assert.Equal(t, !stays[c], conn.isClosed(), c.token)
				if stays[c] {
					assert.Empty(t, resp)
				} else {
					require.Len(t, resp, 1)
					assert.EqualValues(t, WSKickOnlineMsg, resp[0].ReqIdentifier)
				}
			}
			assert.False(t, bobConn.isClosed(), "another user is never affected")
			assert.False(t, bob.closed.Load())

			assert.Equal(t, tc.kicked, auth.kicked)
			if tc.invalidate {
				require.Len(t, auth.invalidated, 1)
				assert.True(t, proto.Equal(&pbAuth.InvalidateTokenReq{PreservedToken: tc.login.token, UserID: "alice",
					PlatformID: int32(tc.login.platform)}, auth.invalidated[0]))
			} else {
				assert.Empty(t, auth.invalidated)
			}
			assert.EqualValues(t, len(tc.left)+1, ws.onlineUserConnNum.Load())
			assert.EqualValues(t, 2, ws.onlineUserNum.Load())
		})
	}
}

func TestMultiLogin_AuthFailureStillKicks(t *testing.T) {
	for _, policy := range []int{constant.AllLoginButSameTermKick, constant.AllLoginButSameClassKick} {
		ws, auth := newGwWsServer(policy)
		auth.err = errGwDownstream
		_, old := loginGw(ws, "alice", constant.IOSPlatformID, "1")
		loginGw(ws, "alice", constant.IOSPlatformID, "2")
		assert.True(t, old.isClosed())
		clients, _ := ws.GetUserAllCons("alice")
		assert.Equal(t, []string{"2"}, gwTokens(clients))
	}
}

func TestRegisterClient_CountsUsersAndConnections(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	a, _ := loginGw(ws, "alice", constant.IOSPlatformID, "1")
	b, _ := loginGw(ws, "alice", constant.WebPlatformID, "2")
	loginGw(ws, "bob", constant.WebPlatformID, "3")
	assert.EqualValues(t, 2, ws.onlineUserNum.Load())
	assert.EqualValues(t, 3, ws.onlineUserConnNum.Load())
	a.close()
	drainGwUnregister(ws)
	assert.EqualValues(t, 2, ws.onlineUserNum.Load(), "alice is still online on the web")
	assert.EqualValues(t, 2, ws.onlineUserConnNum.Load())
	b.close()
	drainGwUnregister(ws)
	assert.EqualValues(t, 1, ws.onlineUserNum.Load())
	assert.EqualValues(t, 1, ws.onlineUserConnNum.Load())
}

func TestKickUserConn_RemovesNotifiesAndCloses(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	a, conn := loginGw(ws, "alice", constant.IOSPlatformID, "1")
	_, other := loginGw(ws, "alice", constant.WebPlatformID, "2")
	require.NoError(t, ws.KickUserConn(a))
	drainGwUnregister(ws)
	assert.True(t, conn.isClosed())
	assert.False(t, other.isClosed())
	assert.EqualValues(t, WSKickOnlineMsg, gwResponses(t, a, conn)[0].ReqIdentifier)
	assert.EqualValues(t, 1, ws.onlineUserConnNum.Load())
	assert.EqualValues(t, 1, ws.onlineUserNum.Load())
}

// KNOWN ISSUE, current behavior. Kicking the last connection of a user removes the user before unregisterClient
// runs, which then finds nothing to delete and does not decrease the counter. onlineUserNum and the Prometheus
// gauge of online users grow with every forced logout and never come back.
func TestKnownIssue_ForcedLogoutLeavesTheUserCounted(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	a, _ := loginGw(ws, "alice", constant.IOSPlatformID, "1")
	require.NoError(t, ws.KickUserConn(a))
	drainGwUnregister(ws)
	_, online := ws.GetUserAllCons("alice")
	assert.False(t, online)
	assert.EqualValues(t, 0, ws.onlineUserConnNum.Load())
	assert.EqualValues(t, 1, ws.onlineUserNum.Load(), "should be 0")
}

func TestRegisterClient_TellsTheOtherNodes(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	ws.msgGatewayConfig.Discovery.Enable = "etcd"
	self, peer, broken := &gwNode{}, &gwNode{}, &gwNode{err: errGwDownstream}
	d := &gwDiscovery{conns: []grpc.ClientConnInterface{self, broken, peer}, self: self}
	ws.disCov = d
	loginGw(ws, "alice", constant.IOSPlatformID, "1")
	want := &msggateway.MultiTerminalLoginCheckReq{UserID: "alice", PlatformID: 1, Token: "1"}
	for _, n := range []*gwNode{peer, broken} {
		require.Eventually(t, func() bool { n.mu.Lock(); defer n.mu.Unlock(); return len(n.calls) == 1 }, gwWait, time.Millisecond)
		assert.True(t, proto.Equal(want, n.calls[0]))
	}
	assert.Empty(t, self.calls)

	// Alone in the cluster nobody is told, and with discovery down the error is reported.
	bob, _ := newGwClient(ws, "bob", constant.IOSPlatformID, "2")
	d.conns = []grpc.ClientConnInterface{self}
	assert.NoError(t, ws.sendUserOnlineInfoToOtherNode(context.Background(), bob))
	d.err = errGwDownstream
	assert.ErrorIs(t, ws.sendUserOnlineInfoToOtherNode(context.Background(), bob), errGwDownstream)
	assert.Empty(t, self.calls)
	assert.EqualValues(t, 1, ws.onlineUserNum.Load())
}

// Logins and disconnects are handled by one goroutine. A gateway node that hangs must not stop it.
func TestRegisterClient_HangingPeerNodeDoesNotBlockRegistration(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	ws.msgGatewayConfig.Discovery.Enable = "etcd"
	entered, release := make(chan time.Time, 1), make(chan struct{})
	peer := &gwNode{invoke: func(ctx context.Context) error {
		deadline, _ := ctx.Deadline()
		entered <- deadline
		<-release
		return nil
	}}
	defer close(release)
	ws.disCov = &gwDiscovery{conns: []grpc.ClientConnInterface{peer}}
	c, _ := newGwClient(ws, "alice", constant.IOSPlatformID, "1")
	start := time.Now()
	done := make(chan struct{})
	go func() { defer close(done); ws.registerClient(c) }()
	nextGw(t, done)
	assert.WithinRange(t, nextGw(t, entered), start, time.Now().Add(notifyNodesTimeout), "the call ends by itself")
}

func TestSetDiscoveryRegistry_ConnectsTheServices(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	cfg := &Config{}
	cfg.Discovery.RpcService.User, cfg.Discovery.RpcService.Push = "user", "push"
	cfg.Discovery.RpcService.Auth, cfg.Discovery.RpcService.Msg = "auth", "msg"
	d := &gwDiscovery{}
	require.NoError(t, ws.SetDiscoveryRegistry(context.Background(), d, cfg))
	assert.ElementsMatch(t, []string{"user", "push", "auth", "msg"}, d.names)
	assert.IsType(t, &GrpcHandler{}, ws.MessageHandler)
	assert.True(t, ws.ready.Load())

	ws, _ = newGwWsServer(constant.DefalutNotKick)
	assert.ErrorIs(t, ws.SetDiscoveryRegistry(context.Background(), &gwDiscovery{err: errGwDownstream}, cfg), errGwDownstream)
	assert.False(t, ws.ready.Load())
}

var _ discovery.Conn = (*gwDiscovery)(nil)
