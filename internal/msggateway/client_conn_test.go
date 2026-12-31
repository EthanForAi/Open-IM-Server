package msggateway

import (
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const gwWait = 10 * time.Second

// deadlineConn reports every read deadline set on the server side of the connection.
type deadlineConn struct {
	net.Conn
	set chan time.Time
}

func (c *deadlineConn) SetReadDeadline(d time.Time) error {
	c.set <- d
	return c.Conn.SetReadDeadline(d)
}

type deadlineListener struct {
	net.Listener
	set chan time.Time
}

func (l *deadlineListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &deadlineConn{Conn: c, set: l.set}, nil
}

// waitExtendedDeadline fails unless a deadline of at least one read timeout after sentAt is set.
func waitExtendedDeadline(t *testing.T, set <-chan time.Time, sentAt time.Time, readTimeout time.Duration) {
	t.Helper()
	timeout := time.After(gwWait)
	for {
		select {
		case d := <-set:
			if !d.Before(sentAt.Add(readTimeout)) {
				return
			}
		case <-timeout:
			t.Fatal("the heartbeat did not extend the read deadline")
		}
	}
}

// dialGwConn connects a real websocket pair and returns both ends.
func dialGwConn(t *testing.T, readLimit int64, readTimeout, ping time.Duration) (ClientConn, *websocket.Conn) {
	t.Helper()
	c, peer, _ := dialGwConnDeadlines(t, readLimit, readTimeout, ping)
	return c, peer
}

func dialGwConnDeadlines(t *testing.T, readLimit int64, readTimeout, ping time.Duration) (ClientConn, *websocket.Conn, <-chan time.Time) {
	t.Helper()
	srvConn := make(chan ClientConn, 1)
	set := make(chan time.Time, 1000)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err == nil {
			srvConn <- NewWebSocketClientConn(c, readLimit, readTimeout, ping)
		}
	}))
	srv.Listener = &deadlineListener{Listener: srv.Listener, set: set}
	srv.Start()
	t.Cleanup(srv.Close)
	peer, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(gwWait)))
	c := <-srvConn
	t.Cleanup(func() { _ = c.Close() })
	return c, peer, set
}

func readGwAsync(c ClientConn) <-chan error {
	ch := make(chan error, 1)
	go func() {
		_, err := c.ReadMessage()
		ch <- err
	}()
	return ch
}

func waitGwErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(gwWait):
		t.Fatal("the read did not return")
		return nil
	}
}

func TestWebSocketConn_BinaryBothWays(t *testing.T) {
	c, peer := dialGwConn(t, 0, gwWait, 0)
	require.NoError(t, peer.WriteMessage(websocket.BinaryMessage, []byte("up")))
	got, err := c.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "up", string(got))

	require.NoError(t, c.WriteMessage([]byte("down1")))
	require.NoError(t, c.WriteMessage([]byte("down2")))
	for _, want := range []string{"down1", "down2"} {
		typ, b, err := peer.ReadMessage()
		require.NoError(t, err)
		assert.Equal(t, websocket.BinaryMessage, typ)
		assert.Equal(t, want, string(b))
	}
}

func TestWebSocketConn_TextPingIsAnsweredWithTheSameBody(t *testing.T) {
	c, peer := dialGwConn(t, 0, gwWait, 0)
	read := readGwAsync(c)
	require.NoError(t, peer.WriteMessage(websocket.TextMessage, []byte(`{"type":"pong"}`)))
	require.NoError(t, peer.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping","body":{"n":1}}`)))
	typ, b, err := peer.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, websocket.TextMessage, typ)
	assert.JSONEq(t, `{"type":"pong","body":{"n":1}}`, string(b))

	require.NoError(t, peer.WriteMessage(websocket.BinaryMessage, []byte("x")))
	assert.NoError(t, waitGwErr(t, read), "text heartbeats are not returned as messages")
}

func TestWebSocketConn_BadTextFrameClosesTheConnection(t *testing.T) {
	for name, frame := range map[string]string{"not json": "hi", "unknown type": `{"type":"chat"}`, "empty": ""} {
		t.Run(name, func(t *testing.T) {
			c, peer := dialGwConn(t, 0, gwWait, 0)
			require.NoError(t, peer.WriteMessage(websocket.TextMessage, []byte(frame)))
			assert.Error(t, waitGwErr(t, readGwAsync(c)))
			_, _, err := peer.ReadMessage()
			assert.Error(t, err)
		})
	}
}

func TestWebSocketConn_ControlPingGetsPongAndKeepsAlive(t *testing.T) {
	start := time.Now()
	c, peer, set := dialGwConnDeadlines(t, 0, time.Minute, 0)
	pong := make(chan string, 1)
	peer.SetPongHandler(func(s string) error { pong <- s; return nil })
	go func() { _, _, _ = peer.ReadMessage() }()
	read := readGwAsync(c)
	waitExtendedDeadline(t, set, start, time.Minute) // the initial one
	sentAt := time.Now()
	require.NoError(t, peer.WriteControl(websocket.PingMessage, []byte("hb"), sentAt.Add(gwWait)))
	assert.Equal(t, "hb", nextGw(t, pong))
	waitExtendedDeadline(t, set, sentAt, time.Minute)
	require.NoError(t, peer.WriteMessage(websocket.BinaryMessage, []byte("x")))
	assert.NoError(t, waitGwErr(t, read))
}

func TestWebSocketConn_SilentPeerTimesOut(t *testing.T) {
	c, peer := dialGwConn(t, 0, 50*time.Millisecond, 0)
	err := waitGwErr(t, readGwAsync(c))
	assert.ErrorContains(t, err, "timeout")
	_, _, err = peer.ReadMessage()
	assert.Error(t, err, "the socket is released")
	assert.Error(t, c.WriteMessage([]byte("x")))
}

func TestWebSocketConn_ServerPingsAndPongExtendsTheDeadline(t *testing.T) {
	c, peer, set := dialGwConnDeadlines(t, 0, time.Minute, 10*time.Millisecond)
	pings := make(chan time.Time, 1000)
	h := peer.PingHandler()
	peer.SetPingHandler(func(s string) error { pings <- time.Now(); return h(s) })
	go func() { _, _, _ = peer.ReadMessage() }()
	readGwAsync(c)
	for range 3 {
		waitExtendedDeadline(t, set, nextGw(t, pings), time.Minute)
	}
}

func TestWebSocketConn_ReadLimitBoundary(t *testing.T) {
	c, peer := dialGwConn(t, 100, gwWait, 0)
	require.NoError(t, peer.WriteMessage(websocket.BinaryMessage, make([]byte, 100)))
	b, err := c.ReadMessage()
	require.NoError(t, err)
	assert.Len(t, b, 100)
	require.NoError(t, peer.WriteMessage(websocket.BinaryMessage, make([]byte, 101)))
	assert.ErrorContains(t, waitGwErr(t, readGwAsync(c)), "read limit")
}

func TestWebSocketConn_CloseFlushesQueuedMessagesAndIsIdempotent(t *testing.T) {
	c, peer := dialGwConn(t, 0, gwWait, 0)
	const n = 100
	for i := range n {
		require.NoError(t, c.WriteMessage([]byte{byte(i)}))
	}
	first := c.Close()
	assert.Equal(t, first, c.Close(), "the first reason wins")
	assert.Equal(t, first, c.WriteMessage([]byte("late")))
	for i := range n {
		_, b, err := peer.ReadMessage()
		require.NoError(t, err, "message %d queued before Close was lost", i)
		assert.True(t, bytes.Equal([]byte{byte(i)}, b))
	}
	_, _, err := peer.ReadMessage()
	assert.Error(t, err)
}

func TestWebSocketConn_FullWriteBufferClosesTheConnection(t *testing.T) {
	c := &websocketClientConn{writer: make(chan *websocketMessage, 2), done: make(chan struct{})}
	srv, _ := dialGwConn(t, 0, gwWait, 0)
	c.conn = srv.(*websocketClientConn).conn // only used for the log line
	require.NoError(t, c.WriteMessage([]byte("1")))
	require.NoError(t, c.WriteMessage([]byte("2")))
	assert.ErrorIs(t, c.WriteMessage([]byte("3")), ErrWriteFull)
	select {
	case <-c.done:
	default:
		t.Fatal("a client that cannot keep up must be disconnected")
	}
}

func TestWebSocketConn_PeerClose(t *testing.T) {
	c, peer := dialGwConn(t, 0, gwWait, 0)
	require.NoError(t, peer.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye"), time.Now().Add(gwWait)))
	assert.ErrorContains(t, waitGwErr(t, readGwAsync(c)), "bye")
}
