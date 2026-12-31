package msggateway

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
)

func gwFrame(t *testing.T, c *Client, req Req) []byte {
	t.Helper()
	b, err := c.Encoder.Encode(req)
	require.NoError(t, err)
	if c.IsCompress {
		b, err = NewGzipCompressor().Compress(b)
		require.NoError(t, err)
	}
	return b
}

func gwReq(identifier int32) Req {
	return Req{ReqIdentifier: identifier, SendID: "alice", OperationID: "op9", MsgIncr: "inc1", Data: []byte("payload")}
}

func TestResetClient_TakesIdentityFromTheHandshake(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	c, _ := newGwClient(ws, "alice", constant.IOSPlatformID, "t1")
	assert.Equal(t, "alice", c.UserID)
	assert.Equal(t, constant.IOSPlatformID, c.PlatformID)
	assert.Equal(t, "t1", c.token)
	assert.IsType(t, GobEncoder{}, c.Encoder)

	c.ctx.info.SDKType = JsSDK
	c.ctx.info.Compression = GzipCompressionProtocol
	c.subUserIDs["old"] = struct{}{}
	c.closed.Store(true)
	c.ResetClient(c.ctx, newGwConn(), ws)
	assert.IsType(t, JsonEncoder{}, c.Encoder)
	assert.True(t, c.IsCompress)
	assert.Empty(t, c.subUserIDs)
	assert.False(t, c.closed.Load())
}

// KNOWN ISSUE, current behavior. The SDK reconnects with background=true when the app is in the background, but
// ResetClient overwrites the flag with false. An iOS device in the background is then treated as reachable:
// the message counts as pushed online and no offline notification is sent. The flag must be kept.
func TestKnownIssue_BackgroundFlagOfHandshakeIsIgnored(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	c, _ := newGwClient(ws, "alice", constant.IOSPlatformID, "t1")
	c.ctx.info.Background = true
	c.ResetClient(c.ctx, newGwConn(), ws)
	ws.registerClient(c)

	assert.False(t, c.IsBackground)
	res := newGwHub(ws).pushToUser(context.Background(), "alice", &sdkws.MsgData{SessionType: constant.SingleChatType})
	assert.True(t, res.OnlinePush, "should be false, so that the offline push is sent")
}

func TestHandleMessage_RoutesEachIdentifier(t *testing.T) {
	for id, want := range map[int32]string{
		WSGetNewestSeq: "GetSeq", WSSendMsg: "SendMessage", WSSendSignalMsg: "SendSignalMessage",
		WSPullMsgBySeqList: "PullMessageBySeqList", WSPullMsg: "GetSeqMessage",
		WSGetConvMaxReadSeq: "GetConversationsHasReadAndMaxSeq", WsPullConvLastMessage: "GetLastMessage",
		WsSetBackgroundStatus: "SetUserDeviceBackground",
	} {
		for _, mode := range []string{"gob", "json+gzip"} {
			t.Run(want+"/"+mode, func(t *testing.T) {
				ws, _ := newGwWsServer(constant.DefalutNotKick)
				h := &gwHandler{resp: []byte("answer")}
				ws.MessageHandler = h
				c, conn := newGwClient(ws, "alice", constant.WebPlatformID, "t")
				if mode != "gob" {
					c.Encoder, c.IsCompress = NewJsonEncoder(), true
				}
				require.NoError(t, c.handleMessage(gwFrame(t, c, gwReq(id))))
				assert.Equal(t, []string{want}, h.called)
				assert.Equal(t, "payload", string(h.data))
				assert.Equal(t, []Resp{{ReqIdentifier: id, MsgIncr: "inc1", OperationID: "op9", Data: []byte("answer")}},
					gwResponses(t, c, conn))
			})
		}
	}
}

func TestHandleMessage_BusinessErrorIsAnsweredAndConnectionStays(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	c, conn := newGwClient(ws, "alice", constant.WebPlatformID, "t")
	for _, tc := range []struct {
		err  error
		code int
	}{{servererrs.ErrMutedInGroup.Wrap(), servererrs.MutedInGroup}, {errGwDownstream, errs.ServerInternalError}} {
		ws.MessageHandler = &gwHandler{err: tc.err}
		conn.written = nil
		require.NoError(t, c.handleMessage(gwFrame(t, c, gwReq(WSSendMsg))))
		resp := gwResponses(t, c, conn)
		require.Len(t, resp, 1)
		assert.Equal(t, tc.code, resp[0].ErrCode)
		assert.Equal(t, "inc1", resp[0].MsgIncr)
		assert.Empty(t, resp[0].Data)
	}
	assert.False(t, conn.isClosed())
}

func TestHandleMessage_BadFramesAreRejectedWithoutReachingTheHandlers(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	h := &gwHandler{}
	ws.MessageHandler = h
	plain, conn := newGwClient(ws, "alice", constant.WebPlatformID, "t")
	zipped, _ := newGwClient(ws, "alice", constant.WebPlatformID, "t")
	zipped.IsCompress = true

	spoof := gwReq(WSSendMsg)
	spoof.SendID = "bob"
	assert.ErrorContains(t, plain.handleMessage(gwFrame(t, plain, spoof)), "userID not same", "impersonation")
	assert.Error(t, plain.handleMessage([]byte("garbage")))
	assert.Error(t, plain.handleMessage(nil))
	assert.Error(t, zipped.handleMessage(gwFrame(t, plain, gwReq(WSSendMsg))), "an uncompressed frame on a compressed connection")
	for _, id := range []int32{0, -1, 1008, WSPushMsg, WSKickOnlineMsg, WSDataError} {
		assert.ErrorContains(t, plain.handleMessage(gwFrame(t, plain, gwReq(id))), "ReqIdentifier failed", id)
	}
	assert.Empty(t, h.called)
	assert.Empty(t, conn.written)
}

// KNOWN ISSUE, current behavior. Req declares operationID and msgIncr as required, but WsServer.Validate does
// nothing, so such requests are executed. Without msgIncr the client cannot match the answer to its request.
func TestKnownIssue_RequiredEnvelopeFieldsAreNotChecked(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	h := &gwHandler{}
	ws.MessageHandler = h
	c, _ := newGwClient(ws, "alice", constant.WebPlatformID, "t")
	require.NoError(t, c.handleMessage(gwFrame(t, c, Req{ReqIdentifier: WSSendMsg, SendID: "alice"})))
	assert.Equal(t, []string{"SendMessage"}, h.called)
}

func TestHandleMessage_BackgroundStatus(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	h := &gwHandler{background: true}
	ws.MessageHandler = h
	c, _ := newGwClient(ws, "alice", constant.IOSPlatformID, "t")
	require.NoError(t, c.handleMessage(gwFrame(t, c, gwReq(WsSetBackgroundStatus))))
	assert.True(t, c.IsBackground)

	h.background, h.err = false, errGwDownstream
	require.NoError(t, c.handleMessage(gwFrame(t, c, gwReq(WsSetBackgroundStatus))))
	assert.True(t, c.IsBackground, "a failed request does not change the state")

	h.err = nil
	require.NoError(t, c.handleMessage(gwFrame(t, c, gwReq(WsSetBackgroundStatus))))
	assert.False(t, c.IsBackground)
}

func TestHandleMessage_LogoutAnswersThenEndsTheConnection(t *testing.T) {
	for name, err := range map[string]error{"ok": nil, "push token not deleted": errGwDownstream} {
		t.Run(name, func(t *testing.T) {
			ws, _ := newGwWsServer(constant.DefalutNotKick)
			ws.MessageHandler = &gwHandler{err: err}
			c, conn := newGwClient(ws, "alice", constant.IOSPlatformID, "t")
			assert.ErrorContains(t, c.handleMessage(gwFrame(t, c, gwReq(WsLogoutMsg))), "user logout")
			resp := gwResponses(t, c, conn)
			require.Len(t, resp, 1)
			assert.EqualValues(t, WsLogoutMsg, resp[0].ReqIdentifier)
			assert.Equal(t, err != nil, resp[0].ErrCode != 0)
		})
	}
}

func TestReadMessage_EndsInExactlyOneUnregister(t *testing.T) {
	run := func(t *testing.T, h *gwHandler, frame func(c *Client) []byte) (*Client, *gwConn) {
		ws, _ := newGwWsServer(constant.DefalutNotKick)
		ws.MessageHandler = h
		c, conn := newGwClient(ws, "alice", constant.IOSPlatformID, "t")
		if frame != nil {
			conn.in <- frame(c)
		}
		if frame == nil {
			close(conn.in)
		}
		done := make(chan struct{})
		go func() { defer close(done); c.readMessage() }()
		select {
		case <-done:
		case <-time.After(gwWait):
			t.Fatal("reader did not stop")
		}
		assert.True(t, conn.isClosed())
		assert.Error(t, c.hbCtx.Err(), "heartbeat stops")
		require.Len(t, ws.unregisterChan, 1)
		assert.Same(t, c, <-ws.unregisterChan)
		c.close()
		assert.Empty(t, ws.unregisterChan, "closing twice unregisters once")
		return c, conn
	}
	t.Run("peer gone", func(t *testing.T) {
		c, _ := run(t, &gwHandler{}, nil)
		assert.Error(t, c.closedErr)
	})
	t.Run("malformed frame", func(t *testing.T) {
		c, _ := run(t, &gwHandler{}, func(*Client) []byte { return []byte("x") })
		assert.Error(t, c.closedErr)
	})
	t.Run("handler panic", func(t *testing.T) {
		c, _ := run(t, &gwHandler{panicOn: "SendMessage"}, func(c *Client) []byte { return gwFrame(t, c, gwReq(WSSendMsg)) })
		assert.ErrorIs(t, c.closedErr, ErrPanic)
	})
	t.Run("logout", func(t *testing.T) {
		_, conn := run(t, &gwHandler{}, func(c *Client) []byte { return gwFrame(t, c, gwReq(WsLogoutMsg)) })
		assert.Len(t, conn.written, 1)
	})
	t.Run("already closed", func(t *testing.T) {
		h := &gwHandler{}
		ws, _ := newGwWsServer(constant.DefalutNotKick)
		ws.MessageHandler = h
		c, conn := newGwClient(ws, "alice", constant.IOSPlatformID, "t")
		conn.in <- gwFrame(t, c, gwReq(WSSendMsg))
		c.close()
		c.readMessage()
		assert.ErrorIs(t, c.closedErr, ErrConnClosed)
		assert.Empty(t, h.called, "a request read after the close is not executed")
	})
}

func TestPushMessage_SeparatesChatAndNotification(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	ctx := mcontext.SetOperationID(context.Background(), "push-op")
	for _, tc := range []struct {
		name, conversationID string
		msg                  *sdkws.MsgData
		notification         bool
	}{
		{"single", "si_alice_bob", &sdkws.MsgData{SendID: "bob", RecvID: "alice", SessionType: constant.SingleChatType}, false},
		{"group", "sg_g1", &sdkws.MsgData{GroupID: "g1", SessionType: constant.ReadGroupChatType}, false},
		{"notification", "n_alice_bob", &sdkws.MsgData{SendID: "bob", RecvID: "alice", SessionType: constant.SingleChatType,
			Options: map[string]bool{constant.IsNotNotification: false}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, conn := newGwClient(ws, "alice", constant.AndroidPlatformID, "t")
			tc.msg.Seq = 42
			require.NoError(t, c.PushMessage(ctx, tc.msg))
			resp := gwResponses(t, c, conn)
			require.Len(t, resp, 1)
			assert.EqualValues(t, WSPushMsg, resp[0].ReqIdentifier)
			assert.Equal(t, "push-op", resp[0].OperationID)
			var got sdkws.PushMessages
			require.NoError(t, proto.Unmarshal(resp[0].Data, &got))
			box, other := got.Msgs, got.NotificationMsgs
			if tc.notification {
				box, other = other, box
			}
			assert.Empty(t, other)
			require.Contains(t, box, tc.conversationID)
			assert.EqualValues(t, 42, box[tc.conversationID].Msgs[0].Seq)
		})
	}
}

func TestClientWrites(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	t.Run("kick notice is sent before closing", func(t *testing.T) {
		c, conn := newGwClient(ws, "alice", constant.AndroidPlatformID, "t")
		require.NoError(t, c.KickOnlineMessage())
		resp := gwResponses(t, c, conn)
		require.Len(t, resp, 1)
		assert.EqualValues(t, WSKickOnlineMsg, resp[0].ReqIdentifier)
		assert.True(t, conn.isClosed())
		assert.Same(t, c, <-ws.unregisterChan)
		require.NoError(t, c.PushUserOnlineStatus([]byte("x")))
		assert.Len(t, conn.written, 1, "nothing is written after the close")
	})
	t.Run("kick closes the connection even if the notice fails", func(t *testing.T) {
		c, conn := newGwClient(ws, "alice", constant.AndroidPlatformID, "t")
		conn.writeErr = errGwDownstream
		assert.ErrorIs(t, c.KickOnlineMessage(), errGwDownstream)
		assert.True(t, conn.isClosed())
		assert.Same(t, c, <-ws.unregisterChan)
	})
	t.Run("online status", func(t *testing.T) {
		c, conn := newGwClient(ws, "alice", constant.AndroidPlatformID, "t")
		c.IsCompress = true
		require.NoError(t, c.PushUserOnlineStatus([]byte("st")))
		assert.Equal(t, []Resp{{ReqIdentifier: WsSubUserOnlineStatus, Data: []byte("st")}}, gwResponses(t, c, conn))
	})
}
