package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	pbauth "github.com/openimsdk/protocol/auth"
	"github.com/openimsdk/tools/discovery"
	"github.com/openimsdk/tools/mcontext"
)

var errAPIDownstream = errors.New("downstream failed")

const parseTokenRPC = "/openim.auth.Auth/parseToken"

type apiCall struct {
	service, method, opUserID string
	admin                     bool
	req                       proto.Message
}

// apiRegistry plays the service discovery and all RPC services. Tokens are "<user>-token".
type apiRegistry struct {
	discovery.SvcDiscoveryRegistry
	mu       sync.Mutex
	calls    []apiCall
	handle   map[string]func(req, resp proto.Message) error // by method name without the service
	missing  string                                         // GetConn fails for this service
	gateways []grpc.ClientConnInterface
	gwErr    error
	kv       func(prefix string) ([][]byte, error)
}

type apiConn struct {
	grpc.ClientConnInterface
	reg     *apiRegistry
	service string
}

func (r *apiRegistry) GetConn(_ context.Context, name string, _ ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	if name == r.missing {
		return nil, errAPIDownstream
	}
	return &apiConn{reg: r, service: name}, nil
}

func (r *apiRegistry) GetConns(context.Context, string, ...grpc.DialOption) ([]grpc.ClientConnInterface, error) {
	return r.gateways, r.gwErr
}

func (r *apiRegistry) GetKeyWithPrefix(_ context.Context, prefix string) ([][]byte, error) {
	return r.kv(prefix)
}

func (c *apiConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	req, resp := args.(proto.Message), reply.(proto.Message)
	if method == parseTokenRPC && c.reg.handle["parseToken"] == nil {
		user, ok := strings.CutSuffix(args.(*pbauth.ParseTokenReq).Token, "-token")
		if !ok {
			return servererrs.ErrTokenInvalid.Wrap()
		}
		reply.(*pbauth.ParseTokenResp).UserID = user
		reply.(*pbauth.ParseTokenResp).PlatformID = 5
		return nil
	}
	c.reg.mu.Lock()
	c.reg.calls = append(c.reg.calls, apiCall{service: c.service, method: method, opUserID: mcontext.GetOpUserID(ctx),
		admin: authverify.IsAdmin(ctx), req: proto.Clone(req)})
	c.reg.mu.Unlock()
	if h := c.reg.handle[method[strings.LastIndex(method, "/")+1:]]; h != nil {
		return h(req, resp)
	}
	return nil
}

func (r *apiRegistry) on(method string, h func(req, resp proto.Message) error) {
	if r.handle == nil {
		r.handle = map[string]func(req, resp proto.Message) error{}
	}
	r.handle[method] = h
}

func (r *apiRegistry) methods() []string {
	out := []string{}
	for _, c := range r.calls {
		out = append(out, c.method[strings.LastIndex(c.method, "/")+1:])
	}
	return out
}

func apiTestConfig() *Config {
	cfg := &Config{}
	cfg.Discovery.Enable = "k8s"
	s := &cfg.Discovery.RpcService
	s.User, s.Friend, s.Group, s.Msg, s.Auth = "user", "friend", "group", "msg", "auth"
	s.Conversation, s.Third, s.Push, s.MessageGateway = "conversation", "third", "push", "gateway"
	cfg.Share.IMAdminUser.UserIDs = []string{"admin"}
	cfg.Share.Secret = "test-secret"
	return cfg
}

func newAPIRouter(t *testing.T, cfg *Config) (*gin.Engine, *apiRegistry) {
	t.Helper()
	reg := &apiRegistry{}
	r, err := newGinRouter(context.Background(), reg, cfg)
	require.NoError(t, err)
	return r, reg
}

type apiReply struct {
	status  int
	header  http.Header
	raw     string
	ErrCode int             `json:"errCode"`
	ErrMsg  string          `json:"errMsg"`
	ErrDlt  string          `json:"errDlt"`
	Data    json.RawMessage `json:"data"`
}

func serveAPI(h http.Handler, method, path string, header map[string]string, body io.Reader) apiReply {
	req := httptest.NewRequest(method, path, body)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	out := apiReply{status: rec.Code, header: rec.Header(), raw: rec.Body.String()}
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return out
}

// postAPI sends body as JSON (a string is sent as is) with a valid token of user.
func postAPI(t *testing.T, h http.Handler, user, path string, body any) apiReply {
	t.Helper()
	s, ok := body.(string)
	if !ok {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		s = string(b)
	}
	return serveAPI(h, http.MethodPost, path, map[string]string{"token": user + "-token", "operationID": "op1"}, strings.NewReader(s))
}

// fillAPIMessage sets every field, so that a field lost on the way is noticed.
func fillAPIMessage(m protoreflect.Message, depth int) {
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		switch {
		case f.IsMap():
			if f.MapValue().Message() != nil && depth == 0 {
				continue
			}
			mp := m.Mutable(f).Map()
			v := mp.NewValue()
			if f.MapValue().Message() != nil {
				fillAPIMessage(v.Message(), depth-1)
			} else {
				v = apiScalar(f.MapValue())
			}
			mp.Set(apiScalar(f.MapKey()).MapKey(), v)
		case f.IsList():
			if f.Message() != nil && depth == 0 {
				continue
			}
			l := m.Mutable(f).List()
			if f.Message() != nil {
				v := l.NewElement()
				fillAPIMessage(v.Message(), depth-1)
				l.Append(v)
			} else {
				l.Append(apiScalar(f))
			}
		case f.Message() != nil:
			if depth > 0 {
				fillAPIMessage(m.Mutable(f).Message(), depth-1)
			}
		default:
			m.Set(f, apiScalar(f))
		}
	}
}

func apiScalar(f protoreflect.FieldDescriptor) protoreflect.Value {
	switch f.Kind() {
	case protoreflect.StringKind:
		if f.Name() == "newContent" {
			return protoreflect.ValueOfString("{}")
		}
		return protoreflect.ValueOfString("1")
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes([]byte("1"))
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	case protoreflect.Int32Kind:
		return protoreflect.ValueOfInt32(1)
	case protoreflect.Int64Kind:
		return protoreflect.ValueOfInt64(1)
	case protoreflect.Uint32Kind:
		return protoreflect.ValueOfUint32(1)
	case protoreflect.Uint64Kind:
		return protoreflect.ValueOfUint64(1)
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(1)
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(1)
	case protoreflect.EnumKind:
		return protoreflect.ValueOfEnum(1)
	default:
		panic("unhandled kind " + f.Kind().String())
	}
}
