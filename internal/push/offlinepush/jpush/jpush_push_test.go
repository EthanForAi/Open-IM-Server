package jpush

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/options"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
)

type jpushRequest struct {
	auth string
	body map[string]any
}

func newJPushFixture(t *testing.T, reply string) (*JPush, *jpushRequest) {
	got := &jpushRequest{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.auth = r.Header.Get("Authorization")
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &got.body)
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	conf := &config.Push{}
	conf.JPush.PushURL = srv.URL
	conf.JPush.AppKey = "app"
	conf.JPush.MasterSecret = "test-master"
	conf.JPush.PushIntent = "intent://open"
	conf.IOSPush.Production = true
	return NewClient(conf), got
}

func TestPush_BuildsTheWholeRequest(t *testing.T) {
	j, got := newJPushFixture(t, `{"sendno":"0","msg_id":"1"}`)
	opts := &options.Opts{Signal: &options.Signal{ClientMsgID: "m1"}, IOSPushSound: "ding", IOSBadgeCount: true, Ex: "extra"}
	require.NoError(t, j.Push(context.Background(), []string{"alice", "bob"}, "title", "content", opts))

	require.Equal(t, "Basic "+base64.StdEncoding.EncodeToString([]byte("app:test-master")), got.auth)
	extras := map[string]any{"ex": "extra", "ClientMsgID": "m1"}
	require.Equal(t, map[string]any{
		"platform": "all",
		"audience": map[string]any{"alias": []any{"alice", "bob"}},
		"notification": map[string]any{
			"alert": "content",
			"android": map[string]any{
				"alert": "content", "title": "title", "extras": extras,
				"intent": map[string]any{"url": "intent://open"},
			},
			"ios": map[string]any{
				"alert": map[string]any{"title": "title", "body": "content"},
				"sound": "ding", "badge": "+1", "extras": extras, "mutable-content": true,
			},
		},
		"message": map[string]any{"msg_content": "content", "title": "title", "extras": extras},
		"options": map[string]any{"apns_production": true},
	}, got.body)
}

func TestPush_LeavesOutWhatIsNotConfigured(t *testing.T) {
	j, got := newJPushFixture(t, `{"sendno":"0"}`)
	j.pushConf.IOSPush.Production = false
	require.NoError(t, j.Push(context.Background(), []string{"alice"}, "t", "c", &options.Opts{Signal: &options.Signal{}}))
	ios := got.body["notification"].(map[string]any)["ios"].(map[string]any)
	require.NotContains(t, ios, "badge")
	require.NotContains(t, ios, "sound")
	require.NotContains(t, ios["extras"], "ClientMsgID")
	require.NotContains(t, got.body["message"].(map[string]any)["extras"], "ClientMsgID")
	require.Equal(t, false, got.body["options"].(map[string]any)["apns_production"])
}

func TestPush_ReportsFailures(t *testing.T) {
	opts := &options.Opts{Signal: &options.Signal{}}
	for name, reply := range map[string]string{
		"vendor error": `{"error":{"code":1011,"message":"no target"}}`,
		"other sendno": `{"sendno":"5"}`,
		"not json":     `<html>`,
	} {
		t.Run(name, func(t *testing.T) {
			j, _ := newJPushFixture(t, reply)
			require.Error(t, j.Push(context.Background(), []string{"alice"}, "t", "c", opts))
		})
	}
	t.Run("server down", func(t *testing.T) {
		j, _ := newJPushFixture(t, "")
		j.pushConf.JPush.PushURL = "http://127.0.0.1:1"
		require.Error(t, j.Push(context.Background(), []string{"alice"}, "t", "c", opts))
	})
}

func TestAuthAndSetAlias_AreNotNeeded(t *testing.T) {
	j := NewClient(&config.Push{})
	token, err := j.Auth("a", "b", 1)
	require.NoError(t, err)
	require.Empty(t, token)
	resp, err := j.SetAlias("cid", "alice")
	require.NoError(t, err)
	require.Empty(t, resp)
}
