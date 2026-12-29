package auth

import (
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v4"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache/cachekey"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/rpccache"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	pbauth "github.com/openimsdk/protocol/auth"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/msggateway"
	"github.com/openimsdk/protocol/sdkws"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/discovery"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/log"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/tokenverify"
)

// TestMain keeps the logger from writing to a logs folder next to the source code.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "openim-auth-test")
	autLogDir = dir
	if err != nil {
		panic(err)
	}
	if err := autLogTo(dir, log.LevelWarn); err != nil {
		panic(err)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func autLogTo(dir string, level int) error {
	return log.InitLoggerFromConfig("test", "test", "", "", level, false, false, dir, 1, 24, "test", false)
}

// The auth tests run the real authServer and the real token controller on an in-memory token cache that uses the Redis keys.

var (
	errAutStorage = errors.New("storage unavailable")
	autSecret     = rand.Text()
	autLogDir     string
)

const autExpireDays = 3

type autTokens struct {
	cache.TokenModel
	hashes    map[string]map[string]int
	temporary map[string]bool
	fail      map[string]error
}

func (c *autTokens) set(key, token string, state int) {
	if c.hashes[key] == nil {
		c.hashes[key] = map[string]int{}
	}
	c.hashes[key][token] = state
}

func (c *autTokens) SetTokenFlagEx(_ context.Context, id string, platform int, token string, flag int) error {
	if err := c.fail["SetTokenFlagEx"]; err != nil {
		return err
	}
	c.set(cachekey.GetTokenKey(id, platform), token, flag)
	return nil
}

func (c *autTokens) GetTokensWithoutError(_ context.Context, id string, platform int) (map[string]int, error) {
	if err := c.fail["GetTokens"]; err != nil {
		return nil, err
	}
	res := map[string]int{}
	maps.Copy(res, c.hashes[cachekey.GetTokenKey(id, platform)])
	return res, nil
}

func (c *autTokens) GetAllTokensWithoutError(_ context.Context, id string) (map[int]map[string]int, error) {
	if err := c.fail["GetAllTokens"]; err != nil {
		return nil, err
	}
	res := map[int]map[string]int{}
	for _, key := range cachekey.GetAllPlatformTokenKey(id) {
		res[cachekey.GetPlatformIDByTokenKey(key)] = maps.Clone(c.hashes[key])
	}
	return res, nil
}

func (c *autTokens) HasTemporaryToken(_ context.Context, id string, platform int, token string) error {
	if !c.temporary[cachekey.GetTemporaryTokenKey(id, platform, token)] {
		return errs.Wrap(redis.Nil)
	}
	return nil
}

func (c *autTokens) SetTokenMapByUidPid(_ context.Context, id string, platform int, m map[string]int) error {
	if err := c.fail["SetTokenMap"]; err != nil {
		return err
	}
	for token, state := range m {
		c.set(cachekey.GetTokenKey(id, platform), token, state)
	}
	return nil
}

func (c *autTokens) BatchSetTokenMapByUidPid(_ context.Context, tokens map[string]map[string]any) error {
	if err := c.fail["BatchSet"]; err != nil {
		return err
	}
	for key, m := range tokens {
		for token, state := range m {
			c.set(key, token, state.(int))
		}
	}
	return nil
}

func (c *autTokens) DeleteTokenByTokenMap(_ context.Context, id string, tokens map[int][]string) error {
	if err := c.fail["Delete"]; err != nil {
		return err
	}
	for platform, list := range tokens {
		for _, token := range list {
			delete(c.hashes[cachekey.GetTokenKey(id, platform)], token)
		}
	}
	return nil
}

func (c *autTokens) DeleteAndSetTemporary(_ context.Context, id string, platform int, list []string) error {
	if err := c.fail["Temporary"]; err != nil {
		return err
	}
	for _, token := range list {
		c.temporary[cachekey.GetTemporaryTokenKey(id, platform, token)] = true
		delete(c.hashes[cachekey.GetTokenKey(id, platform)], token)
	}
	return nil
}

type autUsers struct {
	pbuser.UserClient
	levels map[string]int32
	err    error
}

func (u *autUsers) GetDesignateUsers(_ context.Context, in *pbuser.GetDesignateUsersReq, _ ...grpc.CallOption) (*pbuser.GetDesignateUsersResp, error) {
	resp := &pbuser.GetDesignateUsersResp{}
	for _, id := range in.UserIDs {
		if level, ok := u.levels[id]; ok {
			resp.UsersInfo = append(resp.UsersInfo, &sdkws.UserInfo{UserID: id, AppMangerLevel: level})
		}
	}
	return resp, u.err
}

// autLoopback answers the token lookup of the local cache with the server itself, as the running service does.
type autLoopback struct {
	pbauth.AuthClient
	srv *authServer
}

func (l *autLoopback) GetExistingToken(ctx context.Context, in *pbauth.GetExistingTokenReq, _ ...grpc.CallOption) (*pbauth.GetExistingTokenResp, error) {
	return l.srv.GetExistingToken(ctx, in)
}

type autGateway struct {
	grpc.ClientConnInterface
	kicked []*msggateway.KickUserOfflineReq
	err    error
}

func (g *autGateway) Invoke(_ context.Context, method string, args, _ any, _ ...grpc.CallOption) error {
	if method != msggateway.MsgGateway_KickUserOffline_FullMethodName {
		return errors.New("unexpected call " + method)
	}
	g.kicked = append(g.kicked, args.(*msggateway.KickUserOfflineReq))
	return g.err
}

type autRegistry struct {
	discovery.Conn
	gateways []*autGateway
	err      error
}

func (r *autRegistry) GetConns(_ context.Context, service string, _ ...grpc.DialOption) ([]grpc.ClientConnInterface, error) {
	if service != "gateway" {
		return nil, errors.New("unexpected service " + service)
	}
	var res []grpc.ClientConnInterface
	for _, g := range r.gateways {
		res = append(res, g)
	}
	return res, r.err
}

type autFixture struct {
	t        *testing.T
	tokens   *autTokens
	users    *autUsers
	registry *autRegistry
	srv      *authServer
}

// newAutFixture has the ordinary user alice, the notification account notice, the robot robot and the administrators imAdmin and root.
// root has no user record.
func newAutFixture(t *testing.T, policy, maxNum int) *autFixture {
	f := &autFixture{
		t:      t,
		tokens: &autTokens{hashes: map[string]map[string]int{}, temporary: map[string]bool{}, fail: map[string]error{}},
		users: &autUsers{levels: map[string]int32{"alice": constant.AppOrdinaryUsers, "bob": 0, "imAdmin": constant.AppAdmin,
			"notice": constant.AppNotificationAdmin, "robot": constant.AppRobotAdmin}},
		registry: &autRegistry{gateways: []*autGateway{{}, {}}},
	}
	admins := []string{"imAdmin", "root"}
	cfg := &Config{}
	cfg.Share.Secret = autSecret
	cfg.Share.MultiLogin = config.MultiLogin{Policy: policy, MaxNumOneEnd: maxNum}
	cfg.RpcConfig.TokenPolicy.Expire = autExpireDays
	cfg.Discovery.RpcService.MessageGateway = "gateway"
	loop := &autLoopback{}
	f.srv = &authServer{
		authDatabase:   controller.NewAuthDatabase(f.tokens, autSecret, autExpireDays, cfg.Share.MultiLogin, admins),
		AuthLocalCache: rpccache.NewAuthLocalCache(&rpcli.AuthClient{AuthClient: loop}, &config.LocalCache{}, nil),
		RegisterCenter: f.registry,
		config:         cfg,
		userClient:     &rpcli.UserClient{UserClient: f.users},
		adminUserIDs:   admins,
	}
	loop.srv = f.srv
	return f
}

func newAutDefault(t *testing.T) *autFixture {
	return newAutFixture(t, constant.AllLoginButSameTermKick, 30)
}

// autAs is a request made by a logged-in user.
func autAs(userID string) context.Context {
	ctx := authverify.WithIMAdminUserIDs(mcontext.NewCtx("op"), []string{"imAdmin", "root"})
	return mcontext.WithOpUserIDContext(ctx, userID)
}

func (f *autFixture) login(userID string, platform int32) string {
	f.t.Helper()
	resp, err := f.srv.GetUserToken(autAs("imAdmin"), &pbauth.GetUserTokenReq{UserID: userID, PlatformID: platform})
	require.NoError(f.t, err)
	return resp.Token
}

func (f *autFixture) loginAdmin() string {
	f.t.Helper()
	resp, err := f.srv.GetAdminToken(autAs(""), &pbauth.GetAdminTokenReq{Secret: autSecret, UserID: "imAdmin"})
	require.NoError(f.t, err)
	return resp.Token
}

func (f *autFixture) parse(token string) (*pbauth.ParseTokenResp, error) {
	return f.srv.ParseToken(autAs(""), &pbauth.ParseTokenReq{Token: token})
}

// state is the stored state of a token, or -1.
func (f *autFixture) state(userID string, platform int, token string) int {
	if state, ok := f.tokens.hashes[cachekey.GetTokenKey(userID, platform)][token]; ok {
		return state
	}
	return -1
}

// seed stores a valid token without applying the login policy.
func (f *autFixture) seed(userID string, platform int) string {
	token := autSign(f.t, jwt.SigningMethodHS256, []byte(autSecret), tokenverify.BuildClaims(userID, platform, autExpireDays))
	f.tokens.set(cachekey.GetTokenKey(userID, platform), token, constant.NormalToken)
	return token
}

func autSign(t *testing.T, method jwt.SigningMethod, key any, claims tokenverify.Claims) string {
	t.Helper()
	token, err := jwt.NewWithClaims(method, claims).SignedString(key)
	require.NoError(t, err)
	return token
}

func autExpired() tokenverify.Claims {
	claims := tokenverify.BuildClaims("alice", constant.IOSPlatformID, 1)
	claims.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Minute))
	return claims
}

func autCode(t *testing.T, err error) int {
	t.Helper()
	require.Error(t, err)
	var code errs.CodeError
	require.ErrorAs(t, errs.Unwrap(err), &code, "not a coded error: %v", err)
	return code.Code()
}

// autNames turns platform IDs into a sorted, readable list.
func autNames(platforms []int) string {
	var names []string
	for _, p := range platforms {
		names = append(names, constant.PlatformIDToName(p))
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}
