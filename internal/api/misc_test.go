package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/third"
	"github.com/openimsdk/tools/discovery"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/stability/ratelimit/bbr"
)

func TestPrometheusDiscovery_Targets(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	for path, key := range map[string]string{
		"api": "api", "user": "user", "group": "group", "msg": "msg", "friend": "friend", "conversation": "conversation",
		"third": "third", "auth": "auth", "push": "push", "msg_gateway": "gateway", "msg_transfer": "message-transfer",
	} {
		reg.kv = func(prefix string) ([][]byte, error) {
			assert.Equal(t, "prometheus_discovery/"+key, prefix)
			return [][]byte{[]byte(`{"target":"h1:1","labels":{"namespace":"default"}}`), []byte(`{"target":"h2:1","labels":{"namespace":"default"}}`)}, nil
		}
		got := serveAPI(r, http.MethodGet, "/prometheus_discovery/"+path, nil, nil)
		assert.JSONEq(t, `[{"targets":["h1:1","h2:1"],"labels":{"namespace":"default"}}]`, got.raw, path)
	}
}

func TestPrometheusDiscovery_NoTargetsAndErrors(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	get := func(values [][]byte, err error) apiReply {
		reg.kv = func(string) ([][]byte, error) { return values, err }
		return serveAPI(r, http.MethodGet, "/prometheus_discovery/api", nil, nil)
	}
	assert.JSONEq(t, `[]`, get(nil, nil).raw)
	assert.JSONEq(t, `[]`, get(nil, errs.Wrap(discovery.ErrNotSupported)).raw, "k8s has its own discovery")
	assert.Equal(t, 500, get(nil, errAPIDownstream).ErrCode)
	assert.Equal(t, 500, get([][]byte{[]byte("x")}, nil).ErrCode)
}

func TestObjectRedirect(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("AccessURL", func(req, resp proto.Message) error {
		assert.Equal(t, "alice/a.png", req.(*third.AccessURLReq).Name)
		assert.Equal(t, map[string]string{"type": "image", "width": "1"}, req.(*third.AccessURLReq).Query)
		resp.(*third.AccessURLResp).Url = "https://storage.example/signed"
		return nil
	})
	got := serveAPI(r, http.MethodGet, "/object/alice/a.png?type=image&width=1&width=2", nil, nil)
	assert.Equal(t, http.StatusFound, got.status)
	assert.Equal(t, "https://storage.example/signed", got.header.Get("Location"))

	for err, status := range map[error]int{errs.ErrArgs.Wrap(): 400, servererrs.ErrRecordNotFound.Wrap(): 404, errAPIDownstream: 500} {
		reg.on("AccessURL", func(_, _ proto.Message) error { return err })
		got = serveAPI(r, http.MethodGet, "/object/x", nil, nil)
		assert.Equal(t, status, got.status)
		assert.Empty(t, got.header.Get("Location"))
	}
}

func TestThird_GrafanaRedirect(t *testing.T) {
	cfg := apiTestConfig()
	cfg.API.Prometheus.GrafanaURL = "http://grafana.example"
	r, _ := newAPIRouter(t, cfg)
	got := serveAPI(r, http.MethodGet, "/third/prometheus", nil, nil)
	assert.Equal(t, http.StatusFound, got.status)
	assert.Equal(t, "http://grafana.example", got.header.Get("Location"))
}

func TestSetURLPrefix(t *testing.T) {
	for _, tc := range []struct {
		header string
		tls    bool
		want   string
	}{
		{"", false, "http://im.example:10002/object/"},
		{"", true, "https://im.example:10002/object/"},
		{"https://proxy.example/api", false, "https://proxy.example/api/object/"},
		{"https://proxy.example/api/", false, "https://proxy.example/api/object/"},
	} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "http://im.example:10002/object/complete_form_data", nil)
		c.Request.Header.Set("X-Request-Api", tc.header)
		c.Request.TLS = nil
		if tc.tls {
			c.Request.TLS = &tls.ConnectionState{}
		}
		var got string
		require.NoError(t, setURLPrefix(c, &got))
		assert.Equal(t, tc.want, got)
	}
}

func rateLimitedEngine(cfg *RateLimiter, handler gin.HandlerFunc) *gin.Engine {
	r := gin.New()
	r.Use(RateLimitMiddleware(cfg))
	r.GET("/", handler)
	return r
}

func TestRateLimit(t *testing.T) {
	for _, tc := range []struct {
		name         string
		enable       bool
		cpuThreshold int64
		status       int
	}{
		{"off", false, 0, http.StatusOK},
		{"cpu below the threshold", true, 1001, http.StatusOK},
		{"overloaded", true, 0, http.StatusTooManyRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered, release := make(chan struct{}, 2), make(chan struct{})
			r := rateLimitedEngine(&RateLimiter{Enable: tc.enable, Window: 10e9, Bucket: 100, CPUThreshold: tc.cpuThreshold}, func(c *gin.Context) {
				if c.Query("slow") != "" {
					entered <- struct{}{}
					<-release
				}
				c.String(http.StatusOK, "done")
			})
			done := make(chan int, 2)
			for range 2 { // two requests in flight are always allowed
				go func() { done <- serveAPI(r, http.MethodGet, "/?slow=1", nil, nil).status }()
			}
			<-entered
			<-entered
			got := serveAPI(r, http.MethodGet, "/", nil, nil)
			assert.Equal(t, tc.status, got.status)
			if tc.status == http.StatusTooManyRequests {
				assert.Equal(t, http.StatusTooManyRequests, got.ErrCode)
				// The value follows the real CPU usage of the machine.
				assert.Contains(t, []string{"1", "2", "3", "4", "5"}, got.header.Get("Retry-After"))
				assert.Equal(t, "0", got.header.Get("X-RateLimit-Remaining"))
				assert.NotContains(t, got.raw, "done")
			}
			close(release)
			assert.Equal(t, []int{200, 200}, []int{<-done, <-done})
			assert.Equal(t, http.StatusOK, serveAPI(r, http.MethodGet, "/", nil, nil).status, "accepted again after the load")
		})
	}
}

func TestRetryAfter_GrowsWithTheLoad(t *testing.T) {
	for _, tc := range []struct {
		cpu, threshold int64
		want           string
	}{{0, 800, "1"}, {639, 800, "1"}, {640, 800, "2"}, {800, 800, "2"}, {960, 800, "5"}, {1000, 850, "4"}, {1000, 1, "5"}, {1000, 0, "5"}} {
		assert.Equal(t, tc.want, calculateBBRRetryAfter(bbr.Stat{CPU: tc.cpu}, tc.threshold), "%d of %d", tc.cpu, tc.threshold)
	}
}

func TestStart_StopsWithItsContext(t *testing.T) {
	cfg := apiTestConfig()
	cfg.API.Api.ListenIP, cfg.API.Api.Ports = "127.0.0.1", []int{0}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, Start(ctx, cfg, &apiRegistry{}, nil), context.Canceled)
	assert.ErrorIs(t, Start(ctx, cfg, &apiRegistry{missing: "msg"}, nil), errAPIDownstream)
}

type invokedConn struct {
	grpc.ClientConnInterface
	invoke func(ctx context.Context, method string, req []byte) ([]byte, error)
}

func (c *invokedConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	b, err := c.invoke(ctx, method, args.([]byte))
	*reply.(*[]byte) = b
	return err
}

type invokeRegistry struct {
	discovery.SvcDiscoveryRegistry
	conn *invokedConn
}

func (r *invokeRegistry) GetConn(_ context.Context, name string, _ ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	if name != "user" {
		return nil, errAPIDownstream
	}
	return r.conn, nil
}

// The endpoint through which standalone instances call each other. The secret is its only protection.
func TestRpcInvoke(t *testing.T) {
	calls := 0
	reg := &invokeRegistry{conn: &invokedConn{invoke: func(ctx context.Context, method string, req []byte) ([]byte, error) {
		calls++
		assert.Equal(t, "/m", method)
		if string(req) == "fail" {
			return nil, servererrs.ErrRecordNotFound.Wrap()
		}
		user := mcontext.GetOpUserID(ctx)
		if authverify.IsAdmin(ctx) {
			user += " as admin"
		}
		return []byte(user), nil
	}}}
	a := &internalApi{secret: "s3", client: reg}
	r := gin.New()
	r.POST("/", a.RpcInvoke)
	call := func(change apiJSON) apiReply {
		body := apiJSON{"service": "user", "method": "/m", "secret": "s3", "op_user_id": "alice"}
		for k, v := range change {
			body[k] = v
		}
		b, _ := json.Marshal(body)
		return serveAPI(r, http.MethodPost, "/", nil, strings.NewReader(string(b)))
	}
	answer := func(got apiReply) string {
		var b []byte
		require.NoError(t, json.Unmarshal(got.Data, &b))
		return string(b)
	}
	assert.Equal(t, "alice", answer(call(nil)))
	assert.Equal(t, "alice as admin", answer(call(apiJSON{"admin": true})))
	assert.Equal(t, 1004, call(apiJSON{"request": []byte("fail")}).ErrCode)

	calls = 0
	for _, field := range []string{"service", "method", "secret"} {
		assert.Equal(t, 1001, call(apiJSON{field: ""}).ErrCode, field)
	}
	assert.Equal(t, 1002, call(apiJSON{"secret": "wrong", "admin": true}).ErrCode)
	assert.Equal(t, 500, call(apiJSON{"service": "unknown"}).ErrCode)
	assert.Equal(t, 1001, serveAPI(r, http.MethodPost, "/", nil, strings.NewReader("x")).ErrCode)
	assert.Zero(t, calls)
}

func TestRpcInvoke_OnlyInStandaloneMode(t *testing.T) {
	r, _ := newAPIRouter(t, apiTestConfig())
	assert.Equal(t, http.StatusNotFound, serveAPI(r, http.MethodPost, "/internal/api_invoke_rpc", map[string]string{"operationID": "o"}, strings.NewReader("{}")).status)
}
