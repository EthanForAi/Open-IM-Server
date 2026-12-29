package authverify

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
)

func atvAs(userID string) context.Context {
	return mcontext.WithOpUserIDContext(WithIMAdminUserIDs(context.Background(), []string{"imAdmin", "root"}), userID)
}

func atvAllowed(t *testing.T, err error) bool {
	t.Helper()
	if err == nil {
		return true
	}
	var code errs.CodeError
	require.ErrorAs(t, errs.Unwrap(err), &code)
	require.Equal(t, errs.NoPermissionError, code.Code())
	return false
}

func TestAccessChecks(t *testing.T) {
	for name, tt := range map[string]struct {
		ctx                         context.Context
		admin, alice, aliceOrBob    bool
		systemAdmin, temporaryAdmin bool
	}{
		"owner":                       {ctx: atvAs("alice"), alice: true, aliceOrBob: true},
		"second owner":                {ctx: atvAs("bob"), aliceOrBob: true},
		"other user":                  {ctx: atvAs("mallory")},
		"not logged in":               {ctx: atvAs("")},
		"empty context":               {ctx: context.Background()},
		"first admin":                 {ctx: atvAs("imAdmin"), admin: true, alice: true, aliceOrBob: true, systemAdmin: true},
		"second admin":                {ctx: atvAs("root"), admin: true, alice: true, aliceOrBob: true, systemAdmin: true},
		"admin ID, no admins known":   {ctx: mcontext.WithOpUserIDContext(context.Background(), "imAdmin")},
		"other user as temp admin":    {ctx: WithTempAdmin(atvAs("mallory")), admin: true, alice: true, aliceOrBob: true, temporaryAdmin: true},
		"nobody as temp admin":        {ctx: WithTempAdmin(context.Background()), admin: true, alice: true, aliceOrBob: true, temporaryAdmin: true},
		"temp admin with wrong value": {ctx: context.WithValue(atvAs("mallory"), ctxTempAdminKey, []string{"0"})},
		"ID differs in case":          {ctx: atvAs("IMADMIN")},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tt.admin, atvAllowed(t, CheckAdmin(tt.ctx)))
			require.Equal(t, tt.admin, IsAdmin(tt.ctx))
			require.Equal(t, tt.systemAdmin, IsSystemAdmin(tt.ctx))
			require.Equal(t, tt.temporaryAdmin, IsTempAdmin(tt.ctx))
			require.Equal(t, tt.alice, atvAllowed(t, CheckAccess(tt.ctx, "alice")))
			require.Equal(t, tt.aliceOrBob, atvAllowed(t, CheckAccessIn(tt.ctx, "alice", "bob")))
			require.Equal(t, tt.admin, atvAllowed(t, CheckAccessIn(tt.ctx)), "no owners")
		})
	}
}

func TestCheckUserIsAdmin_LooksAtTheGivenUser(t *testing.T) {
	require.True(t, CheckUserIsAdmin(atvAs("alice"), "root"))
	require.False(t, CheckUserIsAdmin(atvAs("imAdmin"), "alice"))
	require.False(t, CheckUserIsAdmin(context.Background(), "imAdmin"))
}

func TestCheckSystemAccount(t *testing.T) {
	for level, want := range map[int32]bool{
		-1: false, constant.IMOrdinaryUser: false, constant.AppOrdinaryUsers: false,
		constant.AppAdmin: true, constant.AppNotificationAdmin: true, constant.AppRobotAdmin: true,
	} {
		require.Equal(t, want, CheckSystemAccount(context.Background(), level), "level %d", level)
	}
}

// The header list decides which values are sent along with an RPC.
func TestWithTempAdmin_IsSentToOtherServices(t *testing.T) {
	headers := func(ctx context.Context) []string { return ctx.Value(constant.RpcCustomHeader).([]string) }
	require.Equal(t, []string{ctxTempAdminKey}, headers(WithTempAdmin(context.Background())))

	original := make([]string, 1, 4)
	original[0] = "other"
	ctx := WithTempAdmin(context.WithValue(context.Background(), constant.RpcCustomHeader, original))
	require.Equal(t, []string{"other", ctxTempAdminKey}, headers(ctx))
	require.Empty(t, original[:2][1], "the list of the caller must not be written to")
	require.Equal(t, headers(ctx), headers(WithTempAdmin(ctx)), "asking twice adds nothing")
}

func TestSecret_ReturnsKey(t *testing.T) {
	key, err := Secret("abc")(nil)
	require.NoError(t, err)
	require.Equal(t, []byte("abc"), key)
}
