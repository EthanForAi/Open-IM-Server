package controller

import (
	"context"
	"testing"

	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache/cachekey"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/tokenverify"
)

const authTestSecret = "unit-test-secret"

// authCache keeps tokens like the redis cache: user -> platform -> token -> flag.
type authCache struct {
	cache.TokenModel
	tokens    map[int]map[string]int
	temporary []string
	batch     map[string]map[string]any
	failAt    string
}

func (c *authCache) fail(name string) error {
	if c.failAt == name {
		return errCtrl
	}
	return nil
}

func (c *authCache) GetAllTokensWithoutError(context.Context, string) (map[int]map[string]int, error) {
	return c.tokens, c.fail("get")
}

func (c *authCache) GetTokensWithoutError(_ context.Context, _ string, platformID int) (map[string]int, error) {
	return c.tokens[platformID], c.fail("get")
}

func (c *authCache) HasTemporaryToken(context.Context, string, int, string) error {
	return c.fail("temporary")
}

func (c *authCache) SetTokenMapByUidPid(_ context.Context, _ string, platformID int, m map[string]int) error {
	c.tokens[platformID] = m
	return c.fail("setMap")
}

func (c *authCache) SetTokenFlagEx(_ context.Context, _ string, platformID int, token string, flag int) error {
	if flag == constant.KickedToken && c.failAt == "kick" || flag == constant.NormalToken && c.failAt == "save" {
		return errCtrl
	}
	if c.tokens[platformID] == nil {
		c.tokens[platformID] = map[string]int{}
	}
	c.tokens[platformID][token] = flag
	return nil
}

func (c *authCache) DeleteTokenByTokenMap(_ context.Context, _ string, tokens map[int][]string) error {
	if err := c.fail("delete"); err != nil {
		return err
	}
	for platformID, list := range tokens {
		for _, token := range list {
			delete(c.tokens[platformID], token)
		}
	}
	return nil
}

func (c *authCache) DeleteAndSetTemporary(_ context.Context, _ string, platformID int, fields []string) error {
	if err := c.fail("admin"); err != nil {
		return err
	}
	for _, token := range fields {
		delete(c.tokens[platformID], token)
	}
	c.temporary = append(c.temporary, fields...)
	return nil
}

func (c *authCache) BatchSetTokenMapByUidPid(_ context.Context, tokens map[string]map[string]any) error {
	c.batch = tokens
	return c.fail("batch")
}

func (c *authCache) count(platformID, flag int) int {
	n := 0
	for _, f := range c.tokens[platformID] {
		if f == flag {
			n++
		}
	}
	return n
}

func authToken(t *testing.T, userID string, platformID int, days int64, secret string) string {
	t.Helper()
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, tokenverify.BuildClaims(userID, platformID, days)).SignedString([]byte(secret))
	require.NoError(t, err)
	return token
}

// newAuth creates a user who already has the given number of valid tokens on each platform.
func newAuth(t *testing.T, policy, limit int, logins map[int]int) (AuthDatabase, *authCache) {
	c := &authCache{tokens: map[int]map[string]int{}}
	for platformID, n := range logins {
		c.tokens[platformID] = map[string]int{}
		for range n {
			c.tokens[platformID][authToken(t, "alice", platformID, 1, authTestSecret)] = constant.NormalToken
		}
	}
	return NewAuthDatabase(c, authTestSecret, 7, config.MultiLogin{Policy: policy, MaxNumOneEnd: limit}, nil), c
}

func TestCreateToken_ContainsUserPlatformAndExpiry(t *testing.T) {
	db, c := newAuth(t, constant.AllLoginButSameTermKick, 0, nil)
	token, err := db.CreateToken(context.Background(), "alice", constant.IOSPlatformID)
	require.NoError(t, err)
	claims, err := tokenverify.GetClaimFromToken(token, authverify.Secret(authTestSecret))
	require.NoError(t, err)
	require.Equal(t, "alice", claims.UserID)
	require.Equal(t, constant.IOSPlatformID, claims.PlatformID)
	require.InDelta(t, 7*24, claims.ExpiresAt.Sub(claims.IssuedAt.Time).Hours(), 0.1)
	require.Equal(t, map[string]int{token: constant.NormalToken}, c.tokens[constant.IOSPlatformID])
}

func TestCreateToken_MultiLoginPolicies(t *testing.T) {
	const ios, android, web, windows, mac = constant.IOSPlatformID, constant.AndroidPlatformID, constant.WebPlatformID, constant.WindowsPlatformID, constant.OSXPlatformID
	tests := []struct {
		name          string
		policy, limit int
		before        map[int]int
		login         int
		after         map[int]int // valid tokens per platform, the new one included
	}{
		{"no kick: below the limit", constant.DefalutNotKick, 3, map[int]int{ios: 2, web: 1}, ios, map[int]int{ios: 3, web: 1}},
		{"no kick: at the limit one is kicked", constant.DefalutNotKick, 3, map[int]int{ios: 3}, ios, map[int]int{ios: 3}},
		{"no kick: other platforms are reduced to the limit", constant.DefalutNotKick, 2, map[int]int{web: 5}, ios, map[int]int{ios: 1, web: 2}},
		{"same terminal: replaces the same platform only", constant.AllLoginButSameTermKick, 0, map[int]int{ios: 2, android: 1, windows: 1}, ios, map[int]int{ios: 1, android: 1, windows: 1}},
		{"same terminal: other platforms keep one", constant.AllLoginButSameTermKick, 0, map[int]int{web: 3}, ios, map[int]int{ios: 1, web: 1}},
		{"pc and other: a phone kicks every non-pc login", constant.PCAndOther, 0, map[int]int{android: 1, web: 1, windows: 2}, ios, map[int]int{ios: 1, android: 0, web: 0, windows: 2}},
		{"pc and other: a pc keeps the only phone", constant.PCAndOther, 0, map[int]int{ios: 2, mac: 1}, windows, map[int]int{windows: 1, ios: 1, mac: 1}},
		{"pc and other: a pc prefers to keep android", constant.PCAndOther, 0, map[int]int{ios: 1, android: 2, web: 1}, windows, map[int]int{windows: 1, android: 1, ios: 0, web: 0}},
		{"same class: phones exclude each other", constant.AllLoginButSameClassKick, 0, map[int]int{android: 1, windows: 1, web: 1}, ios, map[int]int{ios: 1, android: 0, windows: 1, web: 1}},
		{"same class: desktops exclude each other", constant.AllLoginButSameClassKick, 0, map[int]int{mac: 2, ios: 1}, windows, map[int]int{windows: 1, mac: 0, ios: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The map of existing tokens has a random order, so one run is not enough.
			for range 10 {
				db, c := newAuth(t, tt.policy, tt.limit, tt.before)
				token, err := db.CreateToken(context.Background(), "alice", tt.login)
				require.NoError(t, err)
				require.Equal(t, constant.NormalToken, c.tokens[tt.login][token], "the new login must stay valid")
				for platformID, want := range tt.after {
					require.Equal(t, want, c.count(platformID, constant.NormalToken), constant.PlatformIDToName(platformID))
					existing := tt.before[platformID]
					if platformID == tt.login {
						existing++
					}
					require.Equal(t, existing-want, c.count(platformID, constant.KickedToken), "kicked on "+constant.PlatformIDToName(platformID))
				}
			}
		})
	}
}

func TestCreateToken_UnknownPolicy(t *testing.T) {
	db, c := newAuth(t, 3, 1, nil)
	_, err := db.CreateToken(context.Background(), "alice", constant.IOSPlatformID)
	require.ErrorContains(t, err, "unknown multiLogin policy")
	require.Empty(t, c.tokens)
}

func TestCreateToken_RemovesUnusableTokens(t *testing.T) {
	db, c := newAuth(t, constant.DefalutNotKick, 30, nil)
	valid := authToken(t, "alice", constant.WebPlatformID, 1, authTestSecret)
	c.tokens[constant.WebPlatformID] = map[string]int{
		valid: constant.NormalToken,
		authToken(t, "alice", constant.WebPlatformID, -1, authTestSecret): constant.NormalToken, // expired
		authToken(t, "alice", constant.WebPlatformID, 1, "an-old-secret"): constant.NormalToken, // signed with another secret
		authToken(t, "alice", constant.WebPlatformID, 1, authTestSecret):  constant.KickedToken,
		"garbage": constant.NormalToken,
	}
	_, err := db.CreateToken(context.Background(), "alice", constant.IOSPlatformID)
	require.NoError(t, err)
	require.Equal(t, map[string]int{valid: constant.NormalToken}, c.tokens[constant.WebPlatformID])
}

func TestCreateToken_OldAdminTokensBecomeTemporary(t *testing.T) {
	db, c := newAuth(t, constant.AllLoginButSameTermKick, 0, map[int]int{constant.AdminPlatformID: 2})
	_, err := db.CreateToken(context.Background(), "alice", constant.IOSPlatformID)
	require.NoError(t, err)
	require.Equal(t, 2, c.count(constant.AdminPlatformID, constant.NormalToken), "another platform does not touch admin tokens")
	require.Empty(t, c.temporary)

	token, err := db.CreateToken(context.Background(), "alice", constant.AdminPlatformID)
	require.NoError(t, err)
	require.Len(t, c.temporary, 2)
	require.Equal(t, map[string]int{token: constant.NormalToken}, c.tokens[constant.AdminPlatformID])
}

func TestCreateToken_NoTokenWhenTheCacheFails(t *testing.T) {
	for _, step := range []string{"get", "delete", "kick", "admin", "save"} {
		t.Run(step, func(t *testing.T) {
			db, c := newAuth(t, constant.AllLoginButSameTermKick, 0, map[int]int{constant.IOSPlatformID: 1, constant.AdminPlatformID: 1})
			c.tokens[constant.WebPlatformID] = map[string]int{"garbage": constant.NormalToken}
			c.failAt = step
			platformID := constant.IOSPlatformID
			if step == "admin" {
				platformID = constant.AdminPlatformID
			}
			token, err := db.CreateToken(context.Background(), "alice", platformID)
			require.ErrorIs(t, err, errCtrl)
			require.Empty(t, token)
		})
	}
}

func TestBatchSetTokenMap_KicksValidTokensOnly(t *testing.T) {
	db, c := newAuth(t, 0, 0, nil)
	a1 := authToken(t, "alice", constant.IOSPlatformID, 1, authTestSecret)
	a2 := authToken(t, "alice", constant.IOSPlatformID, 1, authTestSecret)
	b := authToken(t, "bob", constant.WebPlatformID, 1, authTestSecret)
	require.NoError(t, db.BatchSetTokenMapByUidPid(context.Background(), []string{a1, "garbage", b, a2}))
	require.Equal(t, map[string]map[string]any{
		cachekey.GetTokenKey("alice", constant.IOSPlatformID): {a1: constant.KickedToken, a2: constant.KickedToken},
		cachekey.GetTokenKey("bob", constant.WebPlatformID):   {b: constant.KickedToken},
	}, c.batch)
	c.failAt = "batch"
	require.ErrorIs(t, db.BatchSetTokenMapByUidPid(context.Background(), nil), errCtrl)
}

func TestAuthDatabase_ReadsAndWritesTheCache(t *testing.T) {
	db, c := newAuth(t, 0, 0, nil)
	require.NoError(t, db.SetTokenMapByUidPid(context.Background(), "alice", 1, map[string]int{"tk": 2}))
	got, err := db.GetTokensWithoutError(context.Background(), "alice", 1)
	require.NoError(t, err)
	require.Equal(t, map[string]int{"tk": 2}, got)
	require.NoError(t, db.GetTemporaryTokensWithoutError(context.Background(), "alice", 1, "tk"))
	c.failAt = "temporary"
	require.ErrorIs(t, db.GetTemporaryTokensWithoutError(context.Background(), "alice", 1, "tk"), errCtrl)
}

// KNOWN ISSUE, current behavior.
// maxNumOneEnd 0 (for example when the line is missing from share.yml) must not break the login.
// With policy 0 the second login on a platform cuts the token list beyond its end and panics.
func TestKnownIssue_LoginPanicsWithoutALoginLimit(t *testing.T) {
	db, _ := newAuth(t, constant.DefalutNotKick, 0, map[int]int{constant.IOSPlatformID: 1})
	require.Panics(t, func() { _, _ = db.CreateToken(context.Background(), "alice", constant.IOSPlatformID) })
}
