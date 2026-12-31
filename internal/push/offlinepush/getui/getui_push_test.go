package getui

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/options"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
)

// getuiCache keeps the vendor token and task ID in memory.
type getuiCache struct {
	cache.ThirdCache
	token, taskID     string
	tokenTTL, taskTTL int64
	getErr, setErr    error
}

func (c *getuiCache) GetGetuiToken(context.Context) (string, error) {
	if c.getErr != nil {
		return "", c.getErr
	}
	if c.token == "" {
		return "", errs.Wrap(redis.Nil)
	}
	return c.token, nil
}

func (c *getuiCache) SetGetuiToken(_ context.Context, token string, ttl int64) error {
	if c.setErr != nil {
		return c.setErr
	}
	c.token, c.tokenTTL = token, ttl
	return nil
}

func (c *getuiCache) SetGetuiTaskID(_ context.Context, taskID string, ttl int64) error {
	c.taskID, c.taskTTL = taskID, ttl
	return c.setErr
}

type getuiCall struct {
	path, token string
	body        map[string]any
}

// getuiServer imitates the vendor. Only validToken is accepted, and /auth hands it out.
type getuiServer struct {
	mu         sync.Mutex
	calls      []getuiCall
	validToken string
	reply      map[string]string // overrides the answer of a path
}

func (s *getuiServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	call := getuiCall{path: r.URL.Path, token: r.Header.Get("token")}
	data, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(data, &call.body)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call)
	if reply, ok := s.reply[call.path]; ok {
		_, _ = io.WriteString(w, reply)
		return
	}
	switch {
	case call.path == authURL:
		_, _ = io.WriteString(w, `{"code":0,"data":{"expire_time":"86400000","token":"`+s.validToken+`"}}`)
	case call.token != s.validToken:
		_, _ = io.WriteString(w, `{"code":10001,"msg":"token expired"}`)
	case call.path == taskURL:
		_, _ = io.WriteString(w, `{"code":0,"data":{"taskid":"task-1"}}`)
	default:
		_, _ = io.WriteString(w, `{"code":0,"msg":"success"}`)
	}
}

func (s *getuiServer) paths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := make([]string, 0, len(s.calls))
	for _, call := range s.calls {
		res = append(res, call.path)
	}
	return res
}

func newGetuiFixture(t *testing.T) (*Client, *getuiServer, *getuiCache) {
	vendor := &getuiServer{validToken: "valid", reply: map[string]string{}}
	srv := httptest.NewServer(vendor)
	t.Cleanup(srv.Close)
	conf := &config.Push{}
	conf.GeTui.PushUrl = srv.URL
	conf.GeTui.AppKey = "app"
	conf.GeTui.MasterSecret = "test-master"
	conf.GeTui.ChannelID = "ch"
	conf.GeTui.ChannelName = "chName"
	c := &getuiCache{token: "valid"}
	return NewClient(conf, c), vendor, c
}

func getuiCtx() context.Context { return mcontext.SetOperationID(context.Background(), "op-1") }

func at(body map[string]any, path ...string) any {
	var cur any = body
	for _, key := range path {
		m, _ := cur.(map[string]any)
		cur = m[key]
	}
	return cur
}

func TestPush_OneUserUsesTheSingleInterface(t *testing.T) {
	c, vendor, _ := newGetuiFixture(t)
	require.NoError(t, c.Push(getuiCtx(), []string{"alice"}, "title", "content", &options.Opts{}))
	require.Equal(t, []string{pushURL}, vendor.paths())
	call := vendor.calls[0]
	require.Equal(t, "valid", call.token)
	require.Equal(t, "op-1", call.body["request_id"])
	require.Equal(t, []any{"alice"}, at(call.body, "audience", "alias"))
	require.Equal(t, "title", at(call.body, "push_message", "notification", "title"))
	require.Equal(t, "content", at(call.body, "push_message", "notification", "body"))
	require.Equal(t, "ch", at(call.body, "push_message", "notification", "channelID"))
	require.Equal(t, "startapp", at(call.body, "push_message", "notification", "click_type"))
	require.Equal(t, "title", at(call.body, "push_channel", "ios", "aps", "alert", "title"))
	require.Equal(t, "content", at(call.body, "push_channel", "ios", "aps", "alert", "body"))
	require.Equal(t, "notify", at(call.body, "push_channel", "ios", "type"))
	require.Equal(t, "+1", at(call.body, "push_channel", "ios", "auto_badge"))
	require.Equal(t, "title", at(call.body, "push_channel", "android", "ups", "notification", "title"))
	require.Equal(t, "content", at(call.body, "push_channel", "android", "ups", "notification", "body"))
}

func TestPush_SeveralUsersShareOneTask(t *testing.T) {
	for _, n := range []int{2, 999} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			c, vendor, _ := newGetuiFixture(t)
			userIDs := make([]string, n)
			for i := range userIDs {
				userIDs[i] = "u" + strconv.Itoa(i)
			}
			require.NoError(t, c.Push(getuiCtx(), userIDs, "title", "content", &options.Opts{}))
			require.Equal(t, []string{taskURL, batchPushURL}, vendor.paths())
			task, push := vendor.calls[0].body, vendor.calls[1].body
			require.Equal(t, "title", at(task, "push_message", "notification", "title"))
			require.EqualValues(t, 300000, at(task, "settings", "ttl"))
			require.Nil(t, task["audience"])
			require.Equal(t, "task-1", push["taskid"])
			require.Equal(t, true, push["is_async"])
			require.Len(t, at(push, "audience", "alias"), n)
		})
	}
}

func TestPush_NoUsers(t *testing.T) {
	c, vendor, _ := newGetuiFixture(t)
	require.ErrorIs(t, c.Push(getuiCtx(), nil, "t", "c", &options.Opts{}), ErrUserIDEmpty)
	require.Empty(t, vendor.paths())
}

func TestPush_FetchesAndCachesTheTokenWhenMissing(t *testing.T) {
	c, vendor, cached := newGetuiFixture(t)
	cached.token = ""
	require.NoError(t, c.Push(getuiCtx(), []string{"alice"}, "t", "c", &options.Opts{}))
	require.Equal(t, []string{authURL, pushURL}, vendor.paths())
	require.Equal(t, "valid", vendor.calls[1].token)
	require.Equal(t, "valid", cached.token)
	require.EqualValues(t, 23*3600, cached.tokenTTL, "must expire before the vendor's 24 hours")
}

func TestPush_StopsWhenNoTokenIsAvailable(t *testing.T) {
	failure := errors.New("redis down")
	tests := []struct {
		name  string
		setup func(*getuiServer, *getuiCache)
		calls []string
	}{
		{"cache cannot be read", func(_ *getuiServer, c *getuiCache) { c.getErr = failure }, []string{}},
		{"vendor refuses the credentials", func(s *getuiServer, c *getuiCache) {
			c.token = ""
			s.reply[authURL] = `{"code":10002,"msg":"bad sign"}`
		}, []string{authURL}},
		{"token cannot be saved", func(_ *getuiServer, c *getuiCache) { c.token, c.setErr = "", failure }, []string{authURL}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, vendor, cached := newGetuiFixture(t)
			tt.setup(vendor, cached)
			require.Error(t, c.Push(getuiCtx(), []string{"alice"}, "t", "c", &options.Opts{}))
			require.Equal(t, tt.calls, vendor.paths())
		})
	}
}

func TestPush_ReportsVendorErrors(t *testing.T) {
	for _, tt := range []struct {
		name, path string
		userIDs    []string
	}{
		{"single push", pushURL, []string{"a"}},
		{"task creation", taskURL, []string{"a", "b"}},
		{"batch push", batchPushURL, []string{"a", "b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, vendor, _ := newGetuiFixture(t)
			vendor.reply[tt.path] = `{"code":20001,"msg":"quota used up"}`
			require.ErrorContains(t, c.Push(getuiCtx(), tt.userIDs, "t", "c", &options.Opts{}), "code 20001, msg quota used up")
		})
	}
	t.Run("answer is not json", func(t *testing.T) {
		c, vendor, _ := newGetuiFixture(t)
		vendor.reply[pushURL] = `<html>`
		require.Error(t, c.Push(getuiCtx(), []string{"a"}, "t", "c", &options.Opts{}))
	})
}

func TestAuth_SignsAppKeyTimestampAndSecret(t *testing.T) {
	c, vendor, _ := newGetuiFixture(t)
	token, expire, err := c.Auth(getuiCtx(), 1700000000000)
	require.NoError(t, err)
	require.Equal(t, "valid", token)
	require.EqualValues(t, 86400000, expire)
	sum := sha256.Sum256([]byte("app" + "1700000000000" + "test-master"))
	require.Equal(t, map[string]any{"sign": hex.EncodeToString(sum[:]), "timestamp": "1700000000000", "appkey": "app"}, vendor.calls[0].body)
}

func TestAuth_RejectsABrokenExpireTime(t *testing.T) {
	c, vendor, _ := newGetuiFixture(t)
	vendor.reply[authURL] = `{"code":0,"data":{"expire_time":"soon","token":"x"}}`
	_, _, err := c.Auth(getuiCtx(), 1)
	require.Error(t, err)
}

func TestGetTaskIDAndSave2Redis_CachesTheTaskID(t *testing.T) {
	c, _, cached := newGetuiFixture(t)
	_, err := c.GetTaskIDAndSave2Redis(getuiCtx(), "valid", newPushReq(c.pushConf, "t", "c"))
	require.NoError(t, err)
	require.Equal(t, "task-1", cached.taskID)
	require.EqualValues(t, 23*3600, cached.taskTTL)

	cached.setErr = errors.New("redis down")
	_, err = c.GetTaskIDAndSave2Redis(getuiCtx(), "valid", PushReq{})
	require.ErrorIs(t, err, cached.setErr)
	_, err = c.GetTaskIDAndSave2Redis(getuiCtx(), "stale", PushReq{})
	require.Error(t, err)
}

// KNOWN ISSUE, current behavior.
// When the vendor no longer accepts the token, the push must be sent again with the new token.
// Only the token is replaced: the push is lost and success is reported.
func TestKnownIssue_ExpiredTokenLosesThePush(t *testing.T) {
	c, vendor, cached := newGetuiFixture(t)
	cached.token = "stale"
	require.NoError(t, c.Push(getuiCtx(), []string{"alice"}, "t", "c", &options.Opts{}))
	require.Equal(t, []string{pushURL, authURL}, vendor.paths())
	require.Equal(t, "valid", cached.token)
}

// KNOWN ISSUE, current behavior.
// With several receivers an expired token must be renewed too. GetTaskID wraps the error, Push does
// not recognize it, and every group push fails until the cached token expires after 23 hours.
func TestKnownIssue_ExpiredTokenIsNotRenewedForSeveralUsers(t *testing.T) {
	c, vendor, cached := newGetuiFixture(t)
	cached.token = "stale"
	for range 2 {
		require.ErrorIs(t, c.Push(getuiCtx(), []string{"alice", "bob"}, "t", "c", &options.Opts{}), ErrTokenExpire)
	}
	require.Equal(t, []string{taskURL, taskURL}, vendor.paths())
	require.Equal(t, "stale", cached.token)
}

// KNOWN ISSUE, current behavior.
// The function should return the new task ID. It returns the token. Nothing calls it today.
func TestKnownIssue_GetTaskIDAndSave2RedisReturnsTheToken(t *testing.T) {
	c, _, _ := newGetuiFixture(t)
	got, err := c.GetTaskIDAndSave2Redis(getuiCtx(), "valid", PushReq{})
	require.NoError(t, err)
	require.Equal(t, "valid", got)
}
