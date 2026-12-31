package fcm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	firebase "firebase.google.com/go/v4"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/errs"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/options"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
)

// fcmCache keeps device tokens and badges in memory.
type fcmCache struct {
	cache.ThirdCache
	tokens   map[string]map[int]string
	badges   map[string]int
	badgeErr error
}

func (c *fcmCache) GetFcmToken(_ context.Context, account string, platformID int) (string, error) {
	if token, ok := c.tokens[account][platformID]; ok {
		return token, nil
	}
	return "", errs.Wrap(redis.Nil)
}

func (c *fcmCache) IncrUserBadgeUnreadCountSum(_ context.Context, userID string) (int, error) {
	if c.badgeErr != nil {
		return 0, c.badgeErr
	}
	c.badges[userID]++
	return c.badges[userID], nil
}

func (c *fcmCache) GetUserBadgeUnreadCountSum(_ context.Context, userID string) (int, error) {
	if c.badgeErr != nil {
		return 1, c.badgeErr
	}
	if n, ok := c.badges[userID]; ok {
		return n, nil
	}
	return 0, errs.Wrap(redis.Nil)
}

type fcmMessage struct {
	Token        string            `json:"token"`
	Data         map[string]string `json:"data"`
	Notification struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	} `json:"notification"`
	APNS struct {
		Payload struct {
			Aps struct {
				Sound string `json:"sound"`
				Badge *int   `json:"badge"`
			} `json:"aps"`
		} `json:"payload"`
	} `json:"apns"`
}

// fcmVendor stands in for the FCM endpoint. No request leaves the process.
type fcmVendor struct {
	mu   sync.Mutex
	sent map[string]fcmMessage // by device token
	bad  string                // tokens with this prefix are refused
}

func (v *fcmVendor) RoundTrip(r *http.Request) (*http.Response, error) {
	var req struct {
		Message fcmMessage `json:"message"`
	}
	data, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(data, &req)
	status, body := http.StatusOK, `{"name":"projects/test/messages/1"}`
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.bad != "" && strings.HasPrefix(req.Message.Token, v.bad) {
		status, body = http.StatusNotFound, `{"error":{"status":"NOT_FOUND","message":"device is gone"}}`
	} else {
		v.sent[req.Message.Token] = req.Message
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

func newFcmFixture(t *testing.T) (*Fcm, *fcmVendor, *fcmCache) {
	vendor := &fcmVendor{sent: map[string]fcmMessage{}}
	ctx := context.Background()
	app, err := firebase.NewApp(ctx, &firebase.Config{ProjectID: "test"}, option.WithHTTPClient(&http.Client{Transport: vendor}))
	require.NoError(t, err)
	client, err := app.Messaging(ctx)
	require.NoError(t, err)
	c := &fcmCache{tokens: map[string]map[int]string{}, badges: map[string]int{}}
	return &Fcm{fcmMsgCli: client, cache: c}, vendor, c
}

func TestPush_ReachesEveryRegisteredDevice(t *testing.T) {
	f, vendor, c := newFcmFixture(t)
	c.tokens["alice"] = map[int]string{
		constant.IOSPlatformID: "a-ios", constant.AndroidPlatformID: "a-android", constant.WebPlatformID: "a-web",
		constant.WindowsPlatformID: "a-windows", // not a push terminal
	}
	c.tokens["bob"] = map[int]string{constant.IOSPlatformID: "b-ios"}
	c.badges["bob"] = 7

	opts := &options.Opts{IOSPushSound: "ding", IOSBadgeCount: true, Ex: "extra"}
	require.NoError(t, f.Push(context.Background(), []string{"alice", "bob", "no-device"}, "title", "content", opts))

	require.Len(t, vendor.sent, 4)
	for token, badge := range map[string]int{"a-ios": 1, "a-android": 1, "a-web": 1, "b-ios": 8} {
		msg, ok := vendor.sent[token]
		require.True(t, ok, token)
		require.Equal(t, "title", msg.Notification.Title)
		require.Equal(t, "content", msg.Notification.Body)
		require.Equal(t, map[string]string{"ex": "extra"}, msg.Data)
		require.Equal(t, "ding", msg.APNS.Payload.Aps.Sound)
		require.Equal(t, badge, *msg.APNS.Payload.Aps.Badge, token)
	}
}

func TestPush_BadgeWithoutCounting(t *testing.T) {
	for name, tt := range map[string]struct {
		badges map[string]int
		want   int
	}{
		"stored number is shown":       {map[string]int{"alice": 5}, 5},
		"at least one when unknown":    {map[string]int{}, 1},
		"at least one when it is zero": {map[string]int{"alice": 0}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			f, vendor, c := newFcmFixture(t)
			c.tokens["alice"] = map[int]string{constant.IOSPlatformID: "a-ios"}
			c.badges = tt.badges
			before := c.badges["alice"]
			require.NoError(t, f.Push(context.Background(), []string{"alice"}, "t", "c", &options.Opts{}))
			require.Equal(t, tt.want, *vendor.sent["a-ios"].APNS.Payload.Aps.Badge)
			require.Equal(t, before, c.badges["alice"], "the stored number must not change")
		})
	}
}

func TestPush_NobodyHasADevice(t *testing.T) {
	f, vendor, _ := newFcmFixture(t)
	require.NoError(t, f.Push(context.Background(), []string{"alice"}, "t", "c", &options.Opts{}))
	require.NoError(t, f.Push(context.Background(), nil, "t", "c", &options.Opts{}))
	require.Empty(t, vendor.sent)
}

func TestPush_BadgeFailureIsReported(t *testing.T) {
	for _, count := range []bool{true, false} {
		f, vendor, c := newFcmFixture(t)
		c.tokens["alice"] = map[int]string{constant.IOSPlatformID: "a-ios"}
		c.badgeErr = errors.New("redis down")
		require.ErrorContains(t, f.Push(context.Background(), []string{"alice"}, "t", "c", &options.Opts{IOSBadgeCount: count}), "1 message send failed")
		require.Empty(t, vendor.sent)
	}
}

func TestPush_OneDeadDeviceDoesNotStopTheOthers(t *testing.T) {
	f, vendor, c := newFcmFixture(t)
	vendor.bad = "dead"
	c.tokens["alice"] = map[int]string{constant.IOSPlatformID: "dead-1", constant.AndroidPlatformID: "a-android"}
	err := f.Push(context.Background(), []string{"alice"}, "t", "c", &options.Opts{})
	require.ErrorContains(t, err, "1 message send failed")
	require.Contains(t, vendor.sent, "a-android")
}

func TestPush_SplitsLargeReceiverLists(t *testing.T) {
	for _, n := range []int{SinglePushCountLimit, SinglePushCountLimit + 1, 2*SinglePushCountLimit + 5} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			f, vendor, c := newFcmFixture(t)
			userIDs := make([]string, n)
			for i := range userIDs {
				userIDs[i] = "u" + strconv.Itoa(i)
				c.tokens[userIDs[i]] = map[int]string{constant.IOSPlatformID: "t" + strconv.Itoa(i)}
			}
			require.NoError(t, f.Push(context.Background(), userIDs, "t", "c", &options.Opts{}))
			require.Len(t, vendor.sent, n)
		})
	}
}

func TestPush_CountsFailuresOfEveryGroup(t *testing.T) {
	f, vendor, c := newFcmFixture(t)
	vendor.bad = "dead"
	userIDs := make([]string, SinglePushCountLimit+10)
	for i := range userIDs {
		userIDs[i] = "u" + strconv.Itoa(i)
		c.tokens[userIDs[i]] = map[int]string{constant.IOSPlatformID: "dead" + strconv.Itoa(i)}
	}
	err := f.Push(context.Background(), userIDs, "t", "c", &options.Opts{})
	require.ErrorContains(t, err, "410 message send failed")
	require.ErrorContains(t, err, "device is gone")
}

// KNOWN ISSUE, current behavior.
// The error must say why sending failed. The reasons of the last group are dropped, and with up to
// 400 messages the last group is the only one.
func TestKnownIssue_ReasonOfAFailedSendIsLost(t *testing.T) {
	f, vendor, c := newFcmFixture(t)
	vendor.bad = "dead"
	c.tokens["alice"] = map[int]string{constant.IOSPlatformID: "dead-1"}
	err := f.Push(context.Background(), []string{"alice"}, "t", "c", &options.Opts{})
	require.ErrorContains(t, err, "1 message send failed;send err:;message err:")
	require.NotContains(t, err.Error(), "device is gone")
}

func TestNewClient_RejectsUnusableCredentials(t *testing.T) {
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "not json") }))
	defer broken.Close()
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	for name, setup := range map[string]func(*config.Push){
		"nothing configured":  func(*config.Push) {},
		"missing file":        func(p *config.Push) { p.FCM.FilePath = "none.json" },
		"url is unreachable":  func(p *config.Push) { p.FCM.AuthURL = closed.URL },
		"url returns garbage": func(p *config.Push) { p.FCM.AuthURL = broken.URL },
	} {
		t.Run(name, func(t *testing.T) {
			conf := &config.Push{}
			setup(conf)
			_, err := NewClient(conf, nil, t.TempDir())
			require.Error(t, err)
		})
	}
}
