package msggateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	pbAuth "github.com/openimsdk/protocol/auth"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/push"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/discovery"
	"github.com/openimsdk/tools/mq/memamq"
)

// Shared fakes for the gateway tests. Nothing here leaves the process, apart from httptest servers.

var errGwDownstream = errors.New("downstream unavailable")

// gwAuthRPC records which tokens the gateway asks the auth service to invalidate.
type gwAuthRPC struct {
	pbAuth.AuthClient
	mu          sync.Mutex
	parsed      []string
	parse       func(token string) (*pbAuth.ParseTokenResp, error)
	invalidated []*pbAuth.InvalidateTokenReq
	kicked      []string
	err         error
}

func (f *gwAuthRPC) ParseToken(_ context.Context, in *pbAuth.ParseTokenReq, _ ...grpc.CallOption) (*pbAuth.ParseTokenResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.parsed = append(f.parsed, in.Token)
	return f.parse(in.Token)
}

func (f *gwAuthRPC) InvalidateToken(_ context.Context, in *pbAuth.InvalidateTokenReq, _ ...grpc.CallOption) (*pbAuth.InvalidateTokenResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.invalidated = append(f.invalidated, in)
	return &pbAuth.InvalidateTokenResp{}, f.err
}

func (f *gwAuthRPC) KickTokens(_ context.Context, in *pbAuth.KickTokensReq, _ ...grpc.CallOption) (*pbAuth.KickTokensResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.kicked = append(f.kicked, in.Tokens...)
	return &pbAuth.KickTokensResp{}, f.err
}

// gwConn is an in-memory client connection.
type gwConn struct {
	mu       sync.Mutex
	in       chan []byte
	written  [][]byte
	closed   bool
	writeErr error
}

func newGwConn() *gwConn { return &gwConn{in: make(chan []byte, 16)} }

func (c *gwConn) ReadMessage() ([]byte, error) {
	b, ok := <-c.in
	if !ok {
		return nil, io.EOF
	}
	return b, nil
}

func (c *gwConn) WriteMessage(m []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.writeErr != nil {
		return c.writeErr
	}
	c.written = append(c.written, m)
	return nil
}

func (c *gwConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *gwConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// gwHandler records the request each identifier was routed to.
type gwHandler struct {
	MessageHandler
	called     []string
	data       []byte
	resp       []byte
	err        error
	background bool
	panicOn    string
}

func (h *gwHandler) hit(name string, req *Req) ([]byte, error) {
	if h.panicOn == name {
		panic("boom")
	}
	h.called = append(h.called, name)
	h.data = append([]byte(nil), req.Data...)
	return h.resp, h.err
}

func (h *gwHandler) GetSeq(_ context.Context, r *Req) ([]byte, error) { return h.hit("GetSeq", r) }
func (h *gwHandler) SendMessage(_ context.Context, r *Req) ([]byte, error) {
	return h.hit("SendMessage", r)
}
func (h *gwHandler) SendSignalMessage(_ context.Context, r *Req) ([]byte, error) {
	return h.hit("SendSignalMessage", r)
}
func (h *gwHandler) PullMessageBySeqList(_ context.Context, r *Req) ([]byte, error) {
	return h.hit("PullMessageBySeqList", r)
}
func (h *gwHandler) GetConversationsHasReadAndMaxSeq(_ context.Context, r *Req) ([]byte, error) {
	return h.hit("GetConversationsHasReadAndMaxSeq", r)
}
func (h *gwHandler) GetSeqMessage(_ context.Context, r *Req) ([]byte, error) {
	return h.hit("GetSeqMessage", r)
}
func (h *gwHandler) UserLogout(_ context.Context, r *Req) ([]byte, error) {
	return h.hit("UserLogout", r)
}
func (h *gwHandler) GetLastMessage(_ context.Context, r *Req) ([]byte, error) {
	return h.hit("GetLastMessage", r)
}
func (h *gwHandler) SetUserDeviceBackground(_ context.Context, r *Req) ([]byte, bool, error) {
	resp, err := h.hit("SetUserDeviceBackground", r)
	return resp, h.background, err
}

// gwOnline is the cluster-wide online state seen by the gateway.
type gwOnline struct {
	platforms map[string][]int32
	err       error
}

func (o *gwOnline) GetUserOnlinePlatform(_ context.Context, userID string) ([]int32, error) {
	return o.platforms[userID], o.err
}
func (o *gwOnline) GetUserOnline(_ context.Context, userID string) (bool, error) {
	return len(o.platforms[userID]) > 0, o.err
}
func (o *gwOnline) GetUsersOnline(context.Context, []string) ([]string, []string, error) {
	return nil, nil, o.err
}
func (o *gwOnline) WaitCache() {}

type gwMsgRPC struct {
	msg.MsgClient
	method string
	req    proto.Message
	err    error
}

func (f *gwMsgRPC) record(name string, in proto.Message) error {
	f.method, f.req = name, in
	return f.err
}

func (f *gwMsgRPC) GetMaxSeq(_ context.Context, in *sdkws.GetMaxSeqReq, _ ...grpc.CallOption) (*sdkws.GetMaxSeqResp, error) {
	return &sdkws.GetMaxSeqResp{MaxSeqs: map[string]int64{"si_a_b": 7}}, f.record("GetMaxSeq", in)
}
func (f *gwMsgRPC) SendMsg(_ context.Context, in *msg.SendMsgReq, _ ...grpc.CallOption) (*msg.SendMsgResp, error) {
	return &msg.SendMsgResp{ServerMsgID: "s1", ClientMsgID: "c1", SendTime: 9}, f.record("SendMsg", in)
}
func (f *gwMsgRPC) PullMessageBySeqs(_ context.Context, in *sdkws.PullMessageBySeqsReq, _ ...grpc.CallOption) (*sdkws.PullMessageBySeqsResp, error) {
	return &sdkws.PullMessageBySeqsResp{Msgs: map[string]*sdkws.PullMsgs{"si_a_b": {IsEnd: true}}}, f.record("PullMessageBySeqs", in)
}
func (f *gwMsgRPC) GetConversationsHasReadAndMaxSeq(_ context.Context, in *msg.GetConversationsHasReadAndMaxSeqReq, _ ...grpc.CallOption) (*msg.GetConversationsHasReadAndMaxSeqResp, error) {
	return &msg.GetConversationsHasReadAndMaxSeqResp{Seqs: map[string]*msg.Seqs{"si_a_b": {MaxSeq: 5, HasReadSeq: 3}}}, f.record("GetConversationsHasReadAndMaxSeq", in)
}
func (f *gwMsgRPC) GetSeqMessage(_ context.Context, in *msg.GetSeqMessageReq, _ ...grpc.CallOption) (*msg.GetSeqMessageResp, error) {
	return &msg.GetSeqMessageResp{Msgs: map[string]*sdkws.PullMsgs{"si_a_b": {IsEnd: true}}}, f.record("GetSeqMessage", in)
}
func (f *gwMsgRPC) GetLastMessage(_ context.Context, in *msg.GetLastMessageReq, _ ...grpc.CallOption) (*msg.GetLastMessageResp, error) {
	return &msg.GetLastMessageResp{Msgs: map[string]*sdkws.MsgData{"si_a_b": {ServerMsgID: "last"}}}, f.record("GetLastMessage", in)
}

type gwPushRPC struct {
	push.PushMsgServiceClient
	req *push.DelUserPushTokenReq
	err error
}

func (f *gwPushRPC) DelUserPushToken(_ context.Context, in *push.DelUserPushTokenReq, _ ...grpc.CallOption) (*push.DelUserPushTokenResp, error) {
	f.req = in
	return &push.DelUserPushTokenResp{}, f.err
}

// gwDiscovery lists the gateway nodes of the cluster.
type gwDiscovery struct {
	discovery.SvcDiscoveryRegistry
	conns []grpc.ClientConnInterface
	self  grpc.ClientConnInterface
	names []string
	err   error
}

func (d *gwDiscovery) GetConns(context.Context, string, ...grpc.DialOption) ([]grpc.ClientConnInterface, error) {
	return d.conns, d.err
}
func (d *gwDiscovery) GetConn(_ context.Context, name string, _ ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	d.names = append(d.names, name)
	if d.err != nil {
		return nil, d.err
	}
	return &gwNode{}, nil
}
func (d *gwDiscovery) IsSelfNode(cc grpc.ClientConnInterface) bool { return cc == d.self }

// gwNode is a connection to another service instance.
type gwNode struct {
	grpc.ClientConnInterface
	mu     sync.Mutex
	calls  []proto.Message
	err    error
	invoke func(ctx context.Context) error
}

func (n *gwNode) Invoke(ctx context.Context, _ string, args, _ any, _ ...grpc.CallOption) error {
	n.mu.Lock()
	n.calls = append(n.calls, args.(proto.Message))
	n.mu.Unlock()
	if n.invoke != nil {
		return n.invoke(ctx)
	}
	return n.err
}

var gwAddrSeq atomic.Int64

func newGwWsServer(policy int, opts ...Option) (*WsServer, *gwAuthRPC) {
	cfg := &Config{}
	cfg.Share.MultiLogin.Policy = policy
	// "k8s" skips telling the other nodes; tests that need them switch it off.
	cfg.Discovery.Enable = "k8s"
	ws := NewWsServer(cfg, append([]Option{WithMaxConnNum(100)}, opts...)...)
	auth := &gwAuthRPC{parse: func(string) (*pbAuth.ParseTokenResp, error) { return &pbAuth.ParseTokenResp{}, nil }}
	ws.authClient = &rpcli.AuthClient{AuthClient: auth}
	ws.MessageHandler = &gwHandler{}
	ws.online = &gwOnline{}
	return ws, auth
}

// newGwClient builds a client that is not registered yet. Every client has its own remote address.
func newGwClient(ws LongConnServer, userID string, platformID int, token string) (*Client, *gwConn) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = fmt.Sprintf("10.0.0.1:%d", gwAddrSeq.Add(1))
	ctx := newContext(httptest.NewRecorder(), req)
	ctx.info = &UserConnContextInfo{UserID: userID, PlatformID: platformID, Token: token, OperationID: "op-" + token, SDKType: GoSDK}
	conn := newGwConn()
	c := new(Client)
	c.ResetClient(ctx, conn, ws)
	return c, conn
}

// drainGwUnregister does what the Run loop does with the closed connections.
func drainGwUnregister(ws *WsServer) {
	for {
		select {
		case c := <-ws.unregisterChan:
			ws.unregisterClient(c)
		default:
			return
		}
	}
}

// loginGw registers a client the way the Run loop does.
func loginGw(ws *WsServer, userID string, platformID int, token string) (*Client, *gwConn) {
	c, conn := newGwClient(ws, userID, platformID, token)
	ws.registerClient(c)
	drainGwUnregister(ws)
	return c, conn
}

func gwResponses(t *testing.T, c *Client, conn *gwConn) []Resp {
	t.Helper()
	conn.mu.Lock()
	defer conn.mu.Unlock()
	out := make([]Resp, 0, len(conn.written))
	for _, b := range conn.written {
		if c.IsCompress {
			var err error
			b, err = NewGzipCompressor().DeCompress(b)
			require.NoError(t, err)
		}
		var r Resp
		require.NoError(t, c.Encoder.Decode(b, &r))
		out = append(out, r)
	}
	return out
}

func gwTokens(clients []*Client) []string {
	out := []string{}
	for _, c := range clients {
		out = append(out, c.token)
	}
	return out
}

func newGwHub(ws LongConnServer) *Server {
	return &Server{
		LongConnServer: ws,
		pushTerminal:   map[int]struct{}{1: {}, 2: {}},
		queue:          memamq.NewMemoryQueue(2, 16),
	}
}

func mustGwMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	require.NoError(t, err)
	return b
}
