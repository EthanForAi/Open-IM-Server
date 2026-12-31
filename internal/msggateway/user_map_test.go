package msggateway

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/openimsdk/protocol/constant"
)

func gwStates(m UserMap) (out []UserState) {
	for {
		select {
		case s := <-m.UserState():
			s.login, s.logout = nil, nil // covered by the callback tests
			out = append(out, s)
		default:
			return out
		}
	}
}

func TestUserMap_SetGetDelete(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	m := ws.clients
	_, ok := m.GetAll("alice")
	assert.False(t, ok)
	_, userOK, clientOK := m.Get("alice", 1)
	assert.False(t, userOK || clientOK)

	ios, _ := newGwClient(ws, "alice", constant.IOSPlatformID, "i")
	web1, _ := newGwClient(ws, "alice", constant.WebPlatformID, "w1")
	web2, _ := newGwClient(ws, "alice", constant.WebPlatformID, "w2")
	for _, c := range []*Client{ios, web1, web2} {
		m.Set("alice", c)
	}
	assert.Equal(t, []UserState{
		{UserID: "alice", Online: []int32{1}},
		{UserID: "alice", Online: []int32{1, 5}},
		{UserID: "alice", Online: []int32{1, 5, 5}},
	}, gwStates(m))

	all, ok := m.GetAll("alice")
	assert.True(t, ok)
	assert.Equal(t, []string{"i", "w1", "w2"}, gwTokens(all))
	web, userOK, clientOK := m.Get("alice", constant.WebPlatformID)
	assert.True(t, userOK && clientOK)
	assert.Equal(t, []string{"w1", "w2"}, gwTokens(web))
	_, userOK, clientOK = m.Get("alice", constant.AndroidPlatformID)
	assert.True(t, userOK)
	assert.False(t, clientOK)

	assert.False(t, m.DeleteClients("alice", nil))
	assert.False(t, m.DeleteClients("bob", []*Client{ios}))
	assert.Empty(t, gwStates(m), "deleting nothing reports nothing")

	assert.False(t, m.DeleteClients("alice", []*Client{ios}))
	assert.Equal(t, []UserState{{UserID: "alice", Online: []int32{5, 5}, Offline: []int32{1}}}, gwStates(m))
	assert.True(t, m.DeleteClients("alice", []*Client{web1, web2}), "the last connection is gone")
	assert.Equal(t, []UserState{{UserID: "alice", Offline: []int32{5, 5}}}, gwStates(m))
	_, ok = m.GetAll("alice")
	assert.False(t, ok)
	assert.False(t, m.DeleteClients("alice", []*Client{web1}), "already deleted")
}

// KNOWN ISSUE, current behavior. GetAll returns the internal slice and DeleteClients compacts it in place.
// While a message is being pushed to all devices of a user, one of them disconnecting shifts the others:
// one device is skipped and another gets the message twice. GetAll should return a copy.
func TestKnownIssue_DisconnectChangesTheClientListBeingPushedTo(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	a, _ := newGwClient(ws, "alice", constant.IOSPlatformID, "a")
	b, _ := newGwClient(ws, "alice", constant.WebPlatformID, "b")
	c, _ := newGwClient(ws, "alice", constant.WindowsPlatformID, "c")
	for _, cl := range []*Client{a, b, c} {
		ws.clients.Set("alice", cl)
	}
	snapshot, _ := ws.clients.GetAll("alice")
	ws.clients.DeleteClients("alice", []*Client{a})
	assert.Equal(t, []string{"b", "c", "c"}, gwTokens(snapshot), "should still be a, b, c")
}

func TestUserMap_ReportsAgainWhenTheClusterStateIsWrong(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	assert.False(t, ws.clients.RecvSubChange("alice", nil), "not connected here")
	c, _ := newGwClient(ws, "alice", constant.IOSPlatformID, "i")
	ws.clients.Set("alice", c)
	gwStates(ws.clients)

	assert.False(t, ws.clients.RecvSubChange("alice", []int32{1, 5}), "the cluster already knows this device")
	assert.Empty(t, gwStates(ws.clients))
	for _, platforms := range [][]int32{nil, {5}} {
		assert.True(t, ws.clients.RecvSubChange("alice", platforms))
		assert.Equal(t, []UserState{{UserID: "alice", Online: []int32{1}}}, gwStates(ws.clients))
	}
}

func TestUserMap_RenewalOnlyIncludesExpiringUsers(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	for _, u := range []string{"old", "new"} {
		c, _ := newGwClient(ws, u, constant.IOSPlatformID, u)
		ws.clients.Set(u, c)
	}
	now := time.Now()
	m := ws.clients.(*userMap)
	m.data["old"].Time = now.Add(-time.Hour)
	deadline := now.Add(-10 * time.Minute)
	assert.Equal(t, []UserState{{UserID: "old", Online: []int32{1}}}, m.GetAllUserStatus(deadline, now))
	assert.Empty(t, m.GetAllUserStatus(deadline, now), "renewed users wait for the next round")
	assert.Empty(t, newUserMap().GetAllUserStatus(deadline, now))
}

func TestUserMap_FullStateChannelDoesNotBlockLogins(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	m := &userMap{data: map[string]*UserPlatform{}, ch: make(chan UserState, 1)}
	for i := range 3 {
		c, _ := newGwClient(ws, fmt.Sprint("u", i), 1, "t")
		m.Set(c.UserID, c)
	}
	assert.Len(t, m.data, 3)
	// The unreported users are picked up by the next renewal.
	assert.Len(t, m.GetAllUserStatus(time.Now().Add(-time.Minute), time.Now()), 2)
}

func TestUserMap_ConcurrentUse(t *testing.T) {
	ws, _ := newGwWsServer(constant.DefalutNotKick)
	var wg sync.WaitGroup
	for i := range 50 {
		c, _ := newGwClient(ws, fmt.Sprint("u", i%5), 1+i%12, "t")
		wg.Go(func() {
			ws.clients.Set(c.UserID, c)
			ws.clients.Get(c.UserID, c.PlatformID)
			ws.clients.DeleteClients(c.UserID, []*Client{c})
		})
	}
	wg.Wait()
	for i := range 5 {
		_, ok := ws.clients.GetAll(fmt.Sprint("u", i))
		assert.False(t, ok)
	}
}

func TestUserPlatform_Empty(t *testing.T) {
	assert.Nil(t, (&UserPlatform{}).PlatformIDs())
	assert.Nil(t, (&UserPlatform{}).PlatformIDSet())
}
