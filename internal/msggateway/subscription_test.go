package msggateway

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/sdkws"
)

func subscribeGw(t *testing.T, ws *WsServer, c *Client, sub, unsub []string) (*sdkws.SubUserOnlineStatusTips, error) {
	t.Helper()
	b, err := ws.SubUserOnlineStatus(context.Background(), c,
		&Req{Data: mustGwMarshal(t, &sdkws.SubUserOnlineStatus{SubscribeUserID: sub, UnsubscribeUserID: unsub})})
	if err != nil {
		return nil, err
	}
	var tips sdkws.SubUserOnlineStatusTips
	require.NoError(t, proto.Unmarshal(b, &tips))
	return &tips, nil
}

func TestSubscribe_AnswersCurrentStatusThenPushesChanges(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	ws.online = &gwOnline{platforms: map[string][]int32{"bob": {1, 5}}}
	alice, conn := newGwClient(ws, "alice", constant.WebPlatformID, "t")

	req := gwReq(WsSubUserOnlineStatus)
	req.Data = mustGwMarshal(t, &sdkws.SubUserOnlineStatus{SubscribeUserID: []string{"bob", "carol"}})
	require.NoError(t, alice.handleMessage(gwFrame(t, alice, req)))
	var tips sdkws.SubUserOnlineStatusTips
	require.NoError(t, proto.Unmarshal(gwResponses(t, alice, conn)[0].Data, &tips))
	assert.True(t, proto.Equal(&sdkws.SubUserOnlineStatusTips{Subscribers: []*sdkws.SubUserOnlineStatusElem{
		{UserID: "bob", OnlinePlatformIDs: []int32{1, 5}}, {UserID: "carol"},
	}}, &tips), "%v", &tips)

	ws.subscriberUserOnlineStatusChanges(context.Background(), "bob", []int32{5})
	ws.subscriberUserOnlineStatusChanges(context.Background(), "nobody", []int32{5})
	resp := gwResponses(t, alice, conn)
	require.Len(t, resp, 2, "only the subscribed user is reported")
	assert.EqualValues(t, WsSubUserOnlineStatus, resp[1].ReqIdentifier)
	require.NoError(t, proto.Unmarshal(resp[1].Data, &tips))
	assert.True(t, proto.Equal(&sdkws.SubUserOnlineStatusTips{Subscribers: []*sdkws.SubUserOnlineStatusElem{
		{UserID: "bob", OnlinePlatformIDs: []int32{5}},
	}}, &tips))
}

func TestSubscribe_UnsubscribeStopsPushes(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	a, connA := newGwClient(ws, "alice", constant.WebPlatformID, "a")
	b, connB := newGwClient(ws, "alice", constant.IOSPlatformID, "b")
	for _, c := range []*Client{a, a, b} { // subscribing twice is harmless
		_, err := subscribeGw(t, ws, c, []string{"bob"}, nil)
		require.NoError(t, err)
	}
	assert.Len(t, ws.subscription.GetClient("bob"), 2)

	tips, err := subscribeGw(t, ws, a, nil, []string{"bob", "never subscribed"})
	require.NoError(t, err)
	assert.Empty(t, tips.Subscribers)
	ws.pushUserIDOnlineStatus(context.Background(), "bob", nil)
	assert.Empty(t, connA.written)
	assert.Len(t, connB.written, 1)

	_, err = subscribeGw(t, ws, b, nil, []string{"bob"})
	require.NoError(t, err)
	assert.Empty(t, ws.subscription.userIDs, "no empty entries are kept")
}

func TestSubscribe_SameUserInBothListsStaysSubscribed(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	c, _ := newGwClient(ws, "alice", constant.WebPlatformID, "a")
	for range 2 {
		_, err := subscribeGw(t, ws, c, []string{"bob"}, []string{"bob"})
		require.NoError(t, err)
		assert.Equal(t, []*Client{c}, ws.subscription.GetClient("bob"))
	}
}

func TestSubscribe_DisconnectRemovesAllSubscriptions(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	c, _ := loginGw(ws, "alice", constant.WebPlatformID, "a")
	_, err := subscribeGw(t, ws, c, []string{"bob", "carol"}, nil)
	require.NoError(t, err)
	c.close()
	drainGwUnregister(ws)
	assert.Empty(t, ws.subscription.userIDs)
	assert.Empty(t, c.subUserIDs)
	ws.subscription.DelClient(c) // again
}

func TestSubscribe_Failures(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	c, _ := newGwClient(ws, "alice", constant.WebPlatformID, "a")
	_, err := ws.SubUserOnlineStatus(context.Background(), c, &Req{Data: []byte{0xff}})
	assert.Error(t, err)
	tips, err := subscribeGw(t, ws, c, nil, nil)
	require.NoError(t, err)
	assert.Empty(t, tips.Subscribers)
	assert.Empty(t, ws.subscription.userIDs)

	ws.online = &gwOnline{err: errGwDownstream}
	_, err = subscribeGw(t, ws, c, []string{"bob"}, nil)
	assert.ErrorIs(t, err, errGwDownstream)
}

func TestSubscribe_OneBrokenSubscriberDoesNotAffectOthers(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	conns := make([]*gwConn, 5)
	for i := range conns {
		c, conn := newGwClient(ws, fmt.Sprint("u", i), constant.WebPlatformID, "a")
		conns[i] = conn
		ws.subscription.Sub(c, []string{"bob"}, nil)
	}
	conns[0].writeErr = errGwDownstream
	ws.pushUserIDOnlineStatus(context.Background(), "bob", []int32{1})
	for _, conn := range conns[1:] {
		assert.Len(t, conn.written, 1)
	}
}

func TestSubscribe_Concurrent(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	var wg sync.WaitGroup
	for i := range 30 {
		c, _ := newGwClient(ws, fmt.Sprint("u", i), constant.WebPlatformID, "a")
		wg.Go(func() {
			ws.subscription.Sub(c, []string{"bob", "carol"}, nil)
			ws.pushUserIDOnlineStatus(context.Background(), "bob", nil)
			ws.subscription.DelClient(c)
		})
	}
	wg.Wait()
	assert.Empty(t, ws.subscription.userIDs)
}
