package auth

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache/cachekey"
	pbauth "github.com/openimsdk/protocol/auth"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/checker"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/log"
	"github.com/openimsdk/tools/tokenverify"
)

const (
	autIOS     = constant.IOSPlatformID
	autAndroid = constant.AndroidPlatformID
	autWindows = constant.WindowsPlatformID
	autMac     = constant.OSXPlatformID
	autWeb     = constant.WebPlatformID
	autIPad    = constant.IPadPlatformID
)

// Requests are validated by the RPC interceptor before they reach the server.
func TestAuthRequestValidation(t *testing.T) {
	for name, tt := range map[string]struct {
		req any
		ok  bool
	}{
		"admin token without user":     {&pbauth.GetAdminTokenReq{Secret: "s"}, false},
		"parse nothing":                {&pbauth.ParseTokenReq{}, false},
		"force logout without user":    {&pbauth.ForceLogoutReq{PlatformID: 1}, false},
		"force logout platform 0":      {&pbauth.ForceLogoutReq{UserID: "a", PlatformID: 0}, false},
		"force logout first platform":  {&pbauth.ForceLogoutReq{UserID: "a", PlatformID: constant.IOSPlatformID}, true},
		"force logout last platform":   {&pbauth.ForceLogoutReq{UserID: "a", PlatformID: constant.BotPlatformID}, true},
		"force logout beyond the last": {&pbauth.ForceLogoutReq{UserID: "a", PlatformID: constant.BotPlatformID + 1}, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := checker.Validate(tt.req)
			if tt.ok {
				require.NoError(t, err)
			} else {
				require.Equal(t, errs.ArgsError, autCode(t, err))
			}
		})
	}
}

func TestGetAdminToken(t *testing.T) {
	f := newAutDefault(t)
	resp, err := f.srv.GetAdminToken(autAs(""), &pbauth.GetAdminTokenReq{Secret: autSecret, UserID: "imAdmin"})
	require.NoError(t, err)
	require.EqualValues(t, autExpireDays*24*60*60, resp.ExpireTimeSeconds)
	parsed, err := f.parse(resp.Token)
	require.NoError(t, err)
	require.Equal(t, "imAdmin", parsed.UserID)
	require.EqualValues(t, constant.AdminPlatformID, parsed.PlatformID)
	require.InDelta(t, time.Now().Unix()+autExpireDays*24*60*60, parsed.ExpireTimeSeconds, 60)
}

func TestGetAdminToken_Rejected(t *testing.T) {
	for name, tt := range map[string]struct {
		secret, user string
		prepare      func(f *autFixture)
		code         int
		err          error
	}{
		"wrong secret":        {secret: autSecret + "x", user: "imAdmin", code: errs.NoPermissionError},
		"no secret":           {user: "imAdmin", code: errs.NoPermissionError},
		"ordinary user":       {secret: autSecret, user: "alice", code: errs.ArgsError},
		"notification user":   {secret: autSecret, user: "notice", code: errs.ArgsError},
		"admin has no record": {secret: autSecret, user: "root", code: errs.RecordNotFoundError},
		"user service down":   {secret: autSecret, user: "imAdmin", prepare: func(f *autFixture) { f.users.err = errAutStorage }, err: errAutStorage},
		"cache down":          {secret: autSecret, user: "imAdmin", prepare: func(f *autFixture) { f.tokens.fail["GetAllTokens"] = errAutStorage }, err: errAutStorage},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAutDefault(t)
			if tt.prepare != nil {
				tt.prepare(f)
			}
			resp, err := f.srv.GetAdminToken(autAs(""), &pbauth.GetAdminTokenReq{Secret: tt.secret, UserID: tt.user})
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.Equal(t, tt.code, autCode(t, err))
			}
			require.Nil(t, resp)
			require.Empty(t, f.tokens.hashes)
		})
	}
}

// Several services may hold an admin token. Getting a new one leaves the old one valid for a few more minutes.
func TestGetAdminToken_OldTokenBecomesTemporary(t *testing.T) {
	f := newAutDefault(t)
	old := f.loginAdmin()
	next := f.loginAdmin()
	require.Equal(t, -1, f.state("imAdmin", constant.AdminPlatformID, old))
	require.True(t, f.tokens.temporary[cachekey.GetTemporaryTokenKey("imAdmin", constant.AdminPlatformID, old)])
	for _, token := range []string{old, next} {
		_, err := f.parse(token)
		require.NoError(t, err)
	}
	clear(f.tokens.temporary) // the few minutes are over
	_, err := f.parse(old)
	require.Equal(t, errs.TokenNotExistError, autCode(t, err))
	_, err = f.parse(next)
	require.NoError(t, err)

	f.tokens.fail["Temporary"] = errAutStorage
	_, err = f.srv.GetAdminToken(autAs(""), &pbauth.GetAdminTokenReq{Secret: autSecret, UserID: "imAdmin"})
	require.ErrorIs(t, err, errAutStorage)
}

func TestGetUserToken(t *testing.T) {
	for _, ctx := range []context.Context{autAs("imAdmin"), authverify.WithTempAdmin(autAs(""))} {
		f := newAutDefault(t)
		resp, err := f.srv.GetUserToken(ctx, &pbauth.GetUserTokenReq{UserID: "alice", PlatformID: autIOS})
		require.NoError(t, err)
		require.EqualValues(t, autExpireDays*24*60*60, resp.ExpireTimeSeconds)
		parsed, err := f.parse(resp.Token)
		require.NoError(t, err)
		require.Equal(t, "alice", parsed.UserID)
		require.EqualValues(t, autIOS, parsed.PlatformID)
	}
}

func TestGetUserToken_Rejected(t *testing.T) {
	for name, tt := range map[string]struct {
		as, user string
		platform int32
		prepare  func(f *autFixture)
		code     int
		err      error
	}{
		"by the user":          {as: "alice", user: "alice", platform: autIOS, code: errs.NoPermissionError},
		"by nobody":            {as: "", user: "alice", platform: autIOS, code: errs.NoPermissionError},
		"admin platform":       {as: "imAdmin", user: "alice", platform: constant.AdminPlatformID, code: errs.NoPermissionError},
		"for an administrator": {as: "imAdmin", user: "imAdmin", platform: autIOS, code: errs.NoPermissionError},
		"notification account": {as: "imAdmin", user: "notice", platform: autIOS, code: errs.ArgsError},
		"robot account":        {as: "imAdmin", user: "robot", platform: autIOS, code: errs.ArgsError},
		"unknown user":         {as: "imAdmin", user: "ghost", platform: autIOS, code: errs.RecordNotFoundError},
		"user service down":    {as: "imAdmin", user: "alice", platform: autIOS, prepare: func(f *autFixture) { f.users.err = errAutStorage }, err: errAutStorage},
		"tokens not readable":  {as: "imAdmin", user: "alice", platform: autIOS, prepare: func(f *autFixture) { f.tokens.fail["GetAllTokens"] = errAutStorage }, err: errAutStorage},
		"token not stored":     {as: "imAdmin", user: "alice", platform: autIOS, prepare: func(f *autFixture) { f.tokens.fail["SetTokenFlagEx"] = errAutStorage }, err: errAutStorage},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAutDefault(t)
			if tt.prepare != nil {
				tt.prepare(f)
			}
			resp, err := f.srv.GetUserToken(autAs(tt.as), &pbauth.GetUserTokenReq{UserID: tt.user, PlatformID: tt.platform})
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.Equal(t, tt.code, autCode(t, err))
			}
			require.Nil(t, resp)
			require.Empty(t, f.tokens.hashes)
		})
	}
}

// KNOWN ISSUE, current behavior. The check of the request creates its errors but does not return them, so a token is issued for a platform
// that does not exist. It is stored under a key without a platform name that the login policy never looks at, so any number of them stay
// valid, and ForceLogout refuses the platform. Platforms outside 1 to 12 must be rejected with 1001.
func TestKnownIssue_TokenForUnknownPlatformEscapesPolicyAndLogout(t *testing.T) {
	for _, platform := range []int32{0, -1, 99} {
		f := newAutDefault(t)
		require.NoError(t, checker.Validate(&pbauth.GetUserTokenReq{UserID: "alice", PlatformID: platform}))
		first, second := f.login("alice", platform), f.login("alice", platform)
		f.login("alice", autIOS)
		for _, token := range []string{first, second} {
			_, err := f.parse(token)
			require.NoError(t, err)
		}
		require.Equal(t, errs.ArgsError, autCode(t, checker.Validate(&pbauth.ForceLogoutReq{UserID: "alice", PlatformID: platform})))
	}
	require.NoError(t, checker.Validate(&pbauth.GetUserTokenReq{}), "the same mistake lets an empty user ID through")
}

func TestParseToken_Rejected(t *testing.T) {
	valid := tokenverify.BuildClaims("alice", autIOS, 1)
	early := tokenverify.BuildClaims("alice", autIOS, 1)
	early.NotBefore = jwt.NewNumericDate(time.Now().Add(time.Hour))
	hs := jwt.SigningMethodHS256
	for name, tt := range map[string]struct {
		token string
		state int // stored state, -1 for not stored
		code  int
	}{
		"kicked":             {autSign(t, hs, []byte(autSecret), valid), constant.KickedToken, errs.TokenKickedError},
		"unknown state":      {autSign(t, hs, []byte(autSecret), valid), constant.InValidToken, errs.TokenUnknownError},
		"not stored":         {autSign(t, hs, []byte(autSecret), valid), -1, errs.TokenNotExistError},
		"expired":            {autSign(t, hs, []byte(autSecret), autExpired()), constant.NormalToken, errs.TokenExpiredError},
		"not valid yet":      {autSign(t, hs, []byte(autSecret), early), constant.NormalToken, errs.TokenNotValidYetError},
		"other secret":       {autSign(t, hs, []byte("other"), valid), constant.NormalToken, errs.TokenUnknownError},
		"not signed at all":  {autSign(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, valid), constant.NormalToken, errs.TokenUnknownError},
		"not a token":        {"nonsense", constant.NormalToken, errs.TokenMalformedError},
		"last part cut away": {"a.b", constant.NormalToken, errs.TokenMalformedError},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAutDefault(t)
			if tt.state >= 0 {
				f.tokens.set(cachekey.GetTokenKey("alice", autIOS), tt.token, tt.state)
			}
			_, err := f.parse(tt.token)
			require.Equal(t, tt.code, autCode(t, err))
		})
	}
}

func TestParseToken_TokenOfOtherSessionDoesNotCount(t *testing.T) {
	f := newAutDefault(t)
	f.login("alice", autIOS)
	unknown := autSign(t, jwt.SigningMethodHS256, []byte(autSecret), tokenverify.BuildClaims("alice", autIOS, 1))
	_, err := f.parse(unknown)
	require.Equal(t, errs.TokenNotExistError, autCode(t, err))
}

func TestParseToken_TemporaryTokenIsForAdministratorsOnly(t *testing.T) {
	f := newAutDefault(t)
	token := autSign(t, jwt.SigningMethodHS256, []byte(autSecret), tokenverify.BuildClaims("alice", autIOS, 1))
	f.tokens.temporary[cachekey.GetTemporaryTokenKey("alice", autIOS, token)] = true
	_, err := f.parse(token)
	require.Equal(t, errs.TokenNotExistError, autCode(t, err))

	admin := autSign(t, jwt.SigningMethodHS256, []byte(autSecret), tokenverify.BuildClaims("imAdmin", constant.AdminPlatformID, 1))
	_, err = f.parse(admin)
	require.Equal(t, errs.TokenNotExistError, autCode(t, err))
	f.tokens.temporary[cachekey.GetTemporaryTokenKey("imAdmin", constant.AdminPlatformID, admin)] = true
	_, err = f.parse(admin) // no other token is stored
	require.NoError(t, err)
}

func TestParseToken_CacheFailure(t *testing.T) {
	f := newAutDefault(t)
	token := f.login("alice", autIOS)
	f.tokens.fail["GetTokens"] = errAutStorage
	_, err := f.parse(token)
	require.ErrorIs(t, err, errAutStorage)
}

func TestForceLogout(t *testing.T) {
	for _, ctx := range []context.Context{autAs("imAdmin"), authverify.WithTempAdmin(autAs("bob"))} {
		f := newAutDefault(t)
		phone, second := f.seed("alice", autIOS), f.seed("alice", autIOS)
		web, bob := f.seed("alice", autWeb), f.seed("bob", autIOS)
		_, err := f.srv.ForceLogout(ctx, &pbauth.ForceLogoutReq{UserID: "alice", PlatformID: autIOS})
		require.NoError(t, err)
		for _, token := range []string{phone, second} {
			_, err = f.parse(token)
			require.Equal(t, errs.TokenKickedError, autCode(t, err))
		}
		for _, token := range []string{web, bob} {
			_, err = f.parse(token)
			require.NoError(t, err, "other platforms and users stay logged in")
		}
		for _, gateway := range f.registry.gateways { // the connection may be on any gateway
			require.Len(t, gateway.kicked, 1)
			require.Equal(t, []string{"alice"}, gateway.kicked[0].KickUserIDList)
			require.EqualValues(t, autIOS, gateway.kicked[0].PlatformID)
		}
	}
}

func TestForceLogout_OnlyAdmin(t *testing.T) {
	for _, id := range []string{"alice", "bob", ""} {
		f := newAutDefault(t)
		token := f.login("alice", autIOS)
		_, err := f.srv.ForceLogout(autAs(id), &pbauth.ForceLogoutReq{UserID: "alice", PlatformID: autIOS})
		require.Equal(t, errs.NoPermissionError, autCode(t, err))
		require.Empty(t, f.registry.gateways[0].kicked)
		_, err = f.parse(token)
		require.NoError(t, err)
	}
}

func TestForceLogout_NotLoggedIn(t *testing.T) {
	f := newAutDefault(t)
	_, err := f.srv.ForceLogout(autAs("imAdmin"), &pbauth.ForceLogoutReq{UserID: "ghost", PlatformID: autIOS})
	require.NoError(t, err)
	require.Empty(t, f.tokens.hashes)
}

func TestForceLogout_Failures(t *testing.T) {
	req := &pbauth.ForceLogoutReq{UserID: "alice", PlatformID: autIOS}
	t.Run("one gateway does not answer", func(t *testing.T) {
		f := newAutDefault(t)
		token := f.login("alice", autIOS)
		f.registry.gateways[0].err = errAutStorage
		_, err := f.srv.ForceLogout(autAs("imAdmin"), req)
		require.NoError(t, err)
		require.Len(t, f.registry.gateways[1].kicked, 1)
		_, err = f.parse(token)
		require.Equal(t, errs.TokenKickedError, autCode(t, err), "the token must be invalid all the same")
	})
	t.Run("gateways unknown", func(t *testing.T) {
		f := newAutDefault(t)
		f.registry.err = errAutStorage
		_, err := f.srv.ForceLogout(autAs("imAdmin"), req)
		require.ErrorIs(t, err, errAutStorage)
	})
	for _, op := range []string{"GetTokens", "SetTokenMap"} {
		t.Run(op, func(t *testing.T) {
			f := newAutDefault(t)
			f.login("alice", autIOS)
			f.tokens.fail[op] = errAutStorage
			_, err := f.srv.ForceLogout(autAs("imAdmin"), req)
			require.ErrorIs(t, err, errAutStorage)
		})
	}
}

func TestInvalidateToken(t *testing.T) {
	f := newAutDefault(t)
	keep, drop, web := f.seed("alice", autIOS), f.seed("alice", autIOS), f.seed("alice", autWeb)
	invalidate := func(preserved string) error {
		_, err := f.srv.InvalidateToken(autAs(""), &pbauth.InvalidateTokenReq{UserID: "alice", PlatformID: autIOS, PreservedToken: preserved})
		return err
	}
	require.NoError(t, invalidate(keep))
	_, err := f.parse(keep)
	require.NoError(t, err)
	_, err = f.parse(drop)
	require.Equal(t, errs.TokenKickedError, autCode(t, err))
	require.NoError(t, invalidate("")) // nothing is kept
	_, err = f.parse(keep)
	require.Equal(t, errs.TokenKickedError, autCode(t, err))
	_, err = f.parse(web)
	require.NoError(t, err)
	for _, op := range []string{"SetTokenMap", "GetTokens"} {
		f.tokens.fail[op] = errAutStorage
		require.ErrorIs(t, invalidate(""), errAutStorage)
	}
}

func TestKickTokens(t *testing.T) {
	f := newAutDefault(t)
	phone, second, web, bob := f.seed("alice", autIOS), f.seed("alice", autIOS), f.seed("alice", autWeb), f.seed("bob", autIOS)
	expired := autSign(t, jwt.SigningMethodHS256, []byte(autSecret), autExpired())
	_, err := f.srv.KickTokens(autAs(""), &pbauth.KickTokensReq{Tokens: []string{"nonsense", phone, expired, web, bob}})
	require.NoError(t, err)
	for _, token := range []string{phone, web, bob} {
		_, err = f.parse(token)
		require.Equal(t, errs.TokenKickedError, autCode(t, err))
	}
	_, err = f.parse(second)
	require.NoError(t, err)
	require.Equal(t, -1, f.state("alice", autIOS, expired), "tokens that cannot be used any more are not stored")
	_, err = f.srv.KickTokens(autAs(""), &pbauth.KickTokensReq{})
	require.NoError(t, err)
	f.tokens.fail["BatchSet"] = errAutStorage
	_, err = f.srv.KickTokens(autAs(""), &pbauth.KickTokensReq{Tokens: []string{second}})
	require.ErrorIs(t, err, errAutStorage)
}

func TestGetExistingToken(t *testing.T) {
	f := newAutDefault(t)
	token := f.login("alice", autIOS)
	get := func(platform int32) (*pbauth.GetExistingTokenResp, error) {
		return f.srv.GetExistingToken(autAs(""), &pbauth.GetExistingTokenReq{UserID: "alice", PlatformID: platform})
	}
	resp, err := get(autIOS)
	require.NoError(t, err)
	require.Equal(t, map[string]int32{token: constant.NormalToken}, resp.TokenStates)
	resp, err = get(autWeb)
	require.NoError(t, err)
	require.Empty(t, resp.TokenStates)
	f.tokens.fail["GetTokens"] = errAutStorage
	_, err = get(autIOS)
	require.ErrorIs(t, err, errAutStorage)
}

// A user is logged in on several platforms with one token each and logs in once more.
func TestMultiLoginPolicy(t *testing.T) {
	const (
		notKick   = constant.DefalutNotKick
		sameTerm  = constant.AllLoginButSameTermKick
		sameClass = constant.AllLoginButSameClassKick
		pcOther   = constant.PCAndOther
	)
	for name, tt := range map[string]struct {
		policy, login int
		before, stay  []int
	}{
		"no kick, same platform":           {notKick, autIOS, []int{autIOS, autWeb}, []int{autIOS, autWeb}},
		"same platform kicks itself":       {sameTerm, autIOS, []int{autIOS, autAndroid, autWeb}, []int{autAndroid, autWeb}},
		"same platform, first login there": {sameTerm, autWindows, []int{autIOS, autAndroid}, []int{autIOS, autAndroid}},
		"same class, phone":                {sameClass, autIOS, []int{autAndroid, autWindows, autWeb, autIPad}, []int{autWindows, autWeb, autIPad}},
		"same class, computer":             {sameClass, autWindows, []int{autMac, autIOS, autWeb}, []int{autIOS, autWeb}},
		"PC and one other, phone":          {pcOther, autIOS, []int{autWindows, autAndroid, autWeb}, []int{autWindows}},
		"PC and one other, computer":       {pcOther, autWindows, []int{autMac, autIOS}, []int{autMac, autIOS}},
		"PC and one other, keeps Android":  {pcOther, autWindows, []int{autIOS, autAndroid, autWeb}, []int{autAndroid}},
	} {
		t.Run(name, func(t *testing.T) {
			for range 20 { // the platforms are visited in random order
				f := newAutFixture(t, tt.policy, 30)
				tokens := map[int]string{}
				for _, p := range tt.before {
					tokens[p] = f.seed("alice", p)
				}
				admin := f.loginAdmin()
				token := f.login("alice", int32(tt.login))
				_, err := f.parse(token)
				require.NoError(t, err, "the new login")
				var stay []int
				for p, old := range tokens {
					if _, err := f.parse(old); err == nil {
						stay = append(stay, p)
					} else {
						require.Equal(t, errs.TokenKickedError, autCode(t, err))
					}
				}
				require.Equal(t, autNames(tt.stay), autNames(stay))
				_, err = f.parse(admin)
				require.NoError(t, err)
			}
		})
	}
}

func TestMultiLoginPolicy_PCAndOtherKeepsOneOther(t *testing.T) {
	f := newAutFixture(t, constant.PCAndOther, 30)
	tokens := []string{f.seed("alice", autIOS), f.seed("alice", autWeb), f.seed("alice", autIPad)}
	f.login("alice", autWindows)
	valid := 0
	for _, token := range tokens {
		if _, err := f.parse(token); err == nil {
			valid++
		}
	}
	require.Equal(t, 1, valid)
}

func TestMultiLoginPolicy_NotKickLimitsTokensPerPlatform(t *testing.T) {
	f := newAutFixture(t, constant.DefalutNotKick, 2)
	web := f.login("alice", autWeb)
	count := func() (valid int) {
		for _, state := range f.tokens.hashes[cachekey.GetTokenKey("alice", autIOS)] {
			if state == constant.NormalToken {
				valid++
			}
		}
		return valid
	}
	for i, want := range []int{1, 2, 2, 2} {
		token := f.login("alice", autIOS)
		require.Equal(t, want, count(), "login %d", i+1)
		_, err := f.parse(token)
		require.NoError(t, err)
	}
	_, err := f.parse(web)
	require.NoError(t, err)
}

// KNOWN ISSUE, current behavior. Over the limit, the server kicks whichever token the map returns first, so a session from a moment ago may
// be ended while the oldest one stays. The oldest token must be kicked.
func TestKnownIssue_LoginLimitKicksRandomTokenInsteadOfOldest(t *testing.T) {
	for range 200 {
		f := newAutFixture(t, constant.DefalutNotKick, 2)
		sign := func(age time.Duration) string {
			claims := tokenverify.BuildClaims("alice", autIOS, autExpireDays)
			claims.IssuedAt = jwt.NewNumericDate(time.Now().Add(-age))
			token := autSign(t, jwt.SigningMethodHS256, []byte(autSecret), claims)
			f.tokens.set(cachekey.GetTokenKey("alice", autIOS), token, constant.NormalToken)
			return token
		}
		oldest, newer := sign(time.Hour), sign(time.Minute)
		f.login("alice", autIOS)
		if f.state("alice", autIOS, newer) == constant.KickedToken {
			require.Equal(t, constant.NormalToken, f.state("alice", autIOS, oldest))
			return
		}
	}
	t.Fatal("the oldest token was kicked every time, the issue seems to be fixed")
}

// KNOWN ISSUE, current behavior. With maxNumOneEnd 0, or without the setting, the second login of a user on the same platform reads past
// the end of a list and panics. The value must be rejected at startup or mean "no limit".
func TestKnownIssue_LoginLimitZeroPanicsOnSecondLogin(t *testing.T) {
	f := newAutFixture(t, constant.DefalutNotKick, 0)
	f.login("alice", autIOS)
	require.Panics(t, func() {
		_, _ = f.srv.GetUserToken(autAs("imAdmin"), &pbauth.GetUserTokenReq{UserID: "alice", PlatformID: autIOS})
	})
}

func TestMultiLoginPolicy_Unknown(t *testing.T) {
	for _, policy := range []int{2, 3, 6, -1} {
		f := newAutFixture(t, policy, 30)
		_, err := f.srv.GetUserToken(autAs("imAdmin"), &pbauth.GetUserTokenReq{UserID: "alice", PlatformID: autIOS})
		require.ErrorContains(t, err, "unknown multiLogin policy")
		require.Empty(t, f.tokens.hashes)
	}
}

func TestLogin_RemovesUselessTokens(t *testing.T) {
	f := newAutFixture(t, constant.DefalutNotKick, 30)
	expired := autSign(t, jwt.SigningMethodHS256, []byte(autSecret), autExpired())
	f.tokens.set(cachekey.GetTokenKey("alice", autIOS), expired, constant.NormalToken)
	kicked := f.seed("alice", autWeb)
	f.tokens.set(cachekey.GetTokenKey("alice", autWeb), kicked, constant.KickedToken)
	valid := f.seed("alice", autWeb)

	f.tokens.fail["Delete"] = errAutStorage
	_, err := f.srv.GetUserToken(autAs("imAdmin"), &pbauth.GetUserTokenReq{UserID: "alice", PlatformID: autIOS})
	require.ErrorIs(t, err, errAutStorage)
	delete(f.tokens.fail, "Delete")

	f.login("alice", autIOS)
	require.Equal(t, -1, f.state("alice", autIOS, expired))
	require.Equal(t, -1, f.state("alice", autWeb, kicked))
	require.Equal(t, constant.NormalToken, f.state("alice", autWeb, valid))
	_, err = f.parse(kicked)
	require.Equal(t, servererrs.ErrTokenNotExist.Code(), autCode(t, err))
}

// KNOWN ISSUE, current behavior. At debug level, which the shipped config includes (remainLogLevel 6), checking a token writes the complete
// token to the log. Anyone who can read the log can act as that user or administrator until the token expires. Tokens must not be written to the log.
func TestKnownIssue_ValidTokensAreWrittenToTheLog(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, autLogTo(dir, log.LevelDebug))
	defer func() { require.NoError(t, autLogTo(autLogDir, log.LevelWarn)) }()
	f := newAutDefault(t)
	tokens := []string{f.loginAdmin(), f.login("alice", autIOS)}
	for _, token := range tokens {
		_, err := f.parse(token)
		require.NoError(t, err)
	}
	log.Flush()
	files, err := filepath.Glob(filepath.Join(dir, "*"))
	require.NoError(t, err)
	var written strings.Builder
	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		written.Write(data)
	}
	for _, token := range tokens {
		require.True(t, strings.Contains(written.String(), token), "the token is not in the log any more")
	}
}
