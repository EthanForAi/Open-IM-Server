package user

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	cbapi "github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/sdkws"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/checker"
	"github.com/openimsdk/tools/errs"
)

type usrCall struct {
	name string
	call func(s *userServer, ctx context.Context) error
}

// usrOwnerCalls work on alice's own data.
var usrOwnerCalls = []usrCall{
	{"UpdateUserInfo", func(s *userServer, ctx context.Context) error {
		_, err := s.UpdateUserInfo(ctx, &pbuser.UpdateUserInfoReq{UserInfo: &sdkws.UserInfo{UserID: "alice", Nickname: "new"}})
		return err
	}},
	{"UpdateUserInfoEx", func(s *userServer, ctx context.Context) error {
		_, err := s.UpdateUserInfoEx(ctx, &pbuser.UpdateUserInfoExReq{UserInfo: &sdkws.UserInfoWithEx{UserID: "alice", Nickname: wrapperspb.String("new")}})
		return err
	}},
	{"SetGlobalRecvMessageOpt", func(s *userServer, ctx context.Context) error {
		_, err := s.SetGlobalRecvMessageOpt(ctx, &pbuser.SetGlobalRecvMessageOptReq{UserID: "alice", GlobalRecvMsgOpt: 2})
		return err
	}},
	{"ProcessUserCommandAdd", func(s *userServer, ctx context.Context) error {
		_, err := s.ProcessUserCommandAdd(ctx, &pbuser.ProcessUserCommandAddReq{UserID: "alice", Type: 1, Uuid: "u2"})
		return err
	}},
	{"ProcessUserCommandDelete", func(s *userServer, ctx context.Context) error {
		_, err := s.ProcessUserCommandDelete(ctx, &pbuser.ProcessUserCommandDeleteReq{UserID: "alice", Type: 1, Uuid: "u1"})
		return err
	}},
	{"ProcessUserCommandUpdate", func(s *userServer, ctx context.Context) error {
		_, err := s.ProcessUserCommandUpdate(ctx, &pbuser.ProcessUserCommandUpdateReq{UserID: "alice", Type: 1, Uuid: "u1", Value: wrapperspb.String("new")})
		return err
	}},
	{"ProcessUserCommandGet", func(s *userServer, ctx context.Context) error {
		_, err := s.ProcessUserCommandGet(ctx, &pbuser.ProcessUserCommandGetReq{UserID: "alice", Type: 1})
		return err
	}},
	{"ProcessUserCommandGetAll", func(s *userServer, ctx context.Context) error {
		_, err := s.ProcessUserCommandGetAll(ctx, &pbuser.ProcessUserCommandGetAllReq{UserID: "alice"})
		return err
	}},
	{"GetUserClientConfig", func(s *userServer, ctx context.Context) error {
		_, err := s.GetUserClientConfig(ctx, &pbuser.GetUserClientConfigReq{UserID: "alice"})
		return err
	}},
}

// usrAdminCalls are for administrators only, even when they concern the caller.
var usrAdminCalls = []usrCall{
	{"AccountCheck", func(s *userServer, ctx context.Context) error {
		_, err := s.AccountCheck(ctx, &pbuser.AccountCheckReq{CheckUserIDs: []string{"alice"}})
		return err
	}},
	{"GetPaginationUsers", func(s *userServer, ctx context.Context) error {
		_, err := s.GetPaginationUsers(ctx, &pbuser.GetPaginationUsersReq{Pagination: usrPaging(1, 10)})
		return err
	}},
	{"UserRegister", func(s *userServer, ctx context.Context) error {
		_, err := s.UserRegister(ctx, &pbuser.UserRegisterReq{Users: []*sdkws.UserInfo{{UserID: "carol", Nickname: "Carol"}}})
		return err
	}},
	{"GetAllUserID", func(s *userServer, ctx context.Context) error {
		_, err := s.GetAllUserID(ctx, &pbuser.GetAllUserIDReq{Pagination: usrPaging(1, 10)})
		return err
	}},
	{"AddNotificationAccount", func(s *userServer, ctx context.Context) error {
		_, err := s.AddNotificationAccount(ctx, &pbuser.AddNotificationAccountReq{UserID: "carol", NickName: "c", AppMangerLevel: constant.AppNotificationAdmin})
		return err
	}},
	{"UpdateNotificationAccountInfo", func(s *userServer, ctx context.Context) error {
		_, err := s.UpdateNotificationAccountInfo(ctx, &pbuser.UpdateNotificationAccountInfoReq{UserID: "notice", NickName: "new"})
		return err
	}},
	{"SearchNotificationAccount", func(s *userServer, ctx context.Context) error {
		_, err := s.SearchNotificationAccount(ctx, &pbuser.SearchNotificationAccountReq{Pagination: usrPaging(1, 10)})
		return err
	}},
	{"SortQuery", func(s *userServer, ctx context.Context) error {
		_, err := s.SortQuery(ctx, &pbuser.SortQueryReq{UserIDName: map[string]string{"alice": ""}})
		return err
	}},
	{"UserRegisterCount", func(s *userServer, ctx context.Context) error {
		_, err := s.UserRegisterCount(ctx, &pbuser.UserRegisterCountReq{Start: 1, End: 2})
		return err
	}},
	{"SetUserClientConfig", func(s *userServer, ctx context.Context) error {
		_, err := s.SetUserClientConfig(ctx, &pbuser.SetUserClientConfigReq{UserID: "alice", Configs: map[string]string{"k": "v"}})
		return err
	}},
	{"DelUserClientConfig", func(s *userServer, ctx context.Context) error {
		_, err := s.DelUserClientConfig(ctx, &pbuser.DelUserClientConfigReq{UserID: "alice", Keys: []string{"k"}})
		return err
	}},
	{"PageUserClientConfig", func(s *userServer, ctx context.Context) error {
		_, err := s.PageUserClientConfig(ctx, &pbuser.PageUserClientConfigReq{UserID: "alice", Pagination: usrPaging(1, 10)})
		return err
	}},
}

func newUsrAccessFixture(t *testing.T) *usrFixture {
	f := newUsrFixture(t)
	f.store.commands = []usrCommand{{"alice", 1, "u1", "value", "ex"}}
	return f
}

func checkUsrDenied(t *testing.T, c usrCall, ctx context.Context) {
	t.Helper()
	f := newUsrAccessFixture(t)
	require.Equal(t, errs.NoPermissionError, usrCode(t, c.call(f.srv, ctx)))
	require.Empty(t, f.notices())
	require.Empty(t, f.store.updates)
	require.Empty(t, f.store.configs)
	require.Len(t, f.store.users, 5)
	require.Equal(t, []usrCommand{{"alice", 1, "u1", "value", "ex"}}, f.store.commands)
}

func TestUserAccess_OnlyOwnerOrAdmin(t *testing.T) {
	for _, c := range usrOwnerCalls {
		t.Run(c.name, func(t *testing.T) {
			for _, ctx := range []context.Context{usrAs("alice"), usrAs("imAdmin"), authverify.WithTempAdmin(usrAs("bob"))} {
				require.NoError(t, c.call(newUsrAccessFixture(t).srv, ctx))
			}
			for _, id := range []string{"bob", "notice", ""} {
				checkUsrDenied(t, c, usrAs(id))
			}
		})
	}
}

func TestUserAccess_OnlyAdmin(t *testing.T) {
	for _, c := range usrAdminCalls {
		t.Run(c.name, func(t *testing.T) {
			for _, ctx := range []context.Context{usrAs("imAdmin"), authverify.WithTempAdmin(usrAs("bob"))} {
				require.NoError(t, c.call(newUsrAccessFixture(t).srv, ctx))
			}
			for _, id := range []string{"alice", "notice", ""} {
				checkUsrDenied(t, c, usrAs(id))
			}
		})
	}
}

// Requests are validated by the RPC interceptor before they reach the server.
func TestUserRequestValidation(t *testing.T) {
	users := func(u ...*sdkws.UserInfo) *pbuser.UserRegisterReq { return &pbuser.UserRegisterReq{Users: u} }
	for name, tt := range map[string]struct {
		req any
		ok  bool
	}{
		"register nobody":               {users(), false},
		"register nil user":             {users(nil), false},
		"register without nickname":     {users(&sdkws.UserInfo{UserID: "a"}), false},
		"register ID with colon":        {users(&sdkws.UserInfo{UserID: "a:b", Nickname: "n"}), false},
		"register ID with space":        {users(&sdkws.UserInfo{UserID: "a b", Nickname: "n"}), false},
		"register ID with underscore":   {users(&sdkws.UserInfo{UserID: "a_1", Nickname: "n"}), true},
		"update without user":           {&pbuser.UpdateUserInfoReq{}, false},
		"update without ID":             {&pbuser.UpdateUserInfoReq{UserInfo: &sdkws.UserInfo{}}, false},
		"update ex without ID":          {&pbuser.UpdateUserInfoExReq{UserInfo: &sdkws.UserInfoWithEx{}}, false},
		"receive option -1":             {&pbuser.SetGlobalRecvMessageOptReq{UserID: "a", GlobalRecvMsgOpt: -1}, false},
		"receive option 0":              {&pbuser.SetGlobalRecvMessageOptReq{UserID: "a", GlobalRecvMsgOpt: 0}, true},
		"receive option 2":              {&pbuser.SetGlobalRecvMessageOptReq{UserID: "a", GlobalRecvMsgOpt: 2}, true},
		"receive option 3":              {&pbuser.SetGlobalRecvMessageOptReq{UserID: "a", GlobalRecvMsgOpt: 3}, false},
		"users page 0":                  {&pbuser.GetPaginationUsersReq{Pagination: usrPaging(0, 10)}, false},
		"all IDs without pagination":    {&pbuser.GetAllUserIDReq{}, false},
		"status of nobody":              {&pbuser.GetUserStatusReq{}, false},
		"command without type":          {&pbuser.ProcessUserCommandAddReq{UserID: "a", Uuid: "u"}, false},
		"command without uuid":          {&pbuser.ProcessUserCommandDeleteReq{UserID: "a", Type: 1}, false},
		"command update without user":   {&pbuser.ProcessUserCommandUpdateReq{Type: 1, Uuid: "u"}, false},
		"account without nickname":      {&pbuser.AddNotificationAccountReq{UserID: "a"}, false},
		"account update without change": {&pbuser.UpdateNotificationAccountInfoReq{UserID: "a"}, false},
		"account search page 0":         {&pbuser.SearchNotificationAccountReq{Pagination: usrPaging(0, 1)}, false},
		"register count start 0":        {&pbuser.UserRegisterCountReq{Start: 0, End: 1}, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := checker.Validate(tt.req)
			if tt.ok {
				require.NoError(t, err)
			} else {
				require.Equal(t, errs.ArgsError, usrCode(t, err))
			}
		})
	}
}

func TestGetDesignateUsers_AnyoneMayRead(t *testing.T) {
	f := newUsrFixture(t)
	resp, err := f.srv.GetDesignateUsers(usrAs("bob"), &pbuser.GetDesignateUsersReq{UserIDs: []string{"alice", "ghost", "alice"}})
	require.NoError(t, err)
	require.Len(t, resp.UsersInfo, 1, "unknown users are left out, repeated ones returned once")
	got := resp.UsersInfo[0]
	require.Equal(t, "Alice", got.Nickname)
	require.Equal(t, "face-alice", got.FaceURL)
	require.Equal(t, "ex-alice", got.Ex)
	require.Equal(t, time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC).UnixMilli(), got.CreateTime)
	resp, err = f.srv.GetDesignateUsers(usrAs("bob"), &pbuser.GetDesignateUsersReq{})
	require.NoError(t, err)
	require.Empty(t, resp.UsersInfo)
	f.failOn("cache.Get")
	_, err = f.srv.GetDesignateUsers(usrAs("bob"), &pbuser.GetDesignateUsersReq{UserIDs: []string{"alice"}})
	require.ErrorIs(t, err, errUsrStorage)
}

func TestUpdateUserInfo(t *testing.T) {
	f := newUsrFixture(t)
	f.srv.config.WebhooksConfig.AfterUpdateUserInfo = config.AfterConfig{Enable: true, Timeout: 5}
	_, err := f.srv.UpdateUserInfo(usrAs("alice"), &pbuser.UpdateUserInfoReq{UserInfo: &sdkws.UserInfo{UserID: "alice", Nickname: "Alicia", GlobalRecvMsgOpt: 1}})
	require.NoError(t, err)
	got := f.store.user("alice")
	require.Equal(t, "Alicia", got.Nickname)
	require.EqualValues(t, 1, got.GlobalRecvMsgOpt)
	require.Equal(t, "face-alice", got.FaceURL, "empty fields are not changed")
	require.Equal(t, "ex-alice", got.Ex)
	require.Equal(t, []usrNotice{{constant.UserInfoUpdatedNotification, "alice", "alice"}}, f.notices())
	hooks := f.hook(cbapi.CallbackAfterUpdateUserInfoCommand)
	require.Len(t, hooks, 1)
	require.Equal(t, "Alicia", hooks[0]["nickName"])
	require.Len(t, f.groups.reqs, 1)
	require.Equal(t, "Alice", f.groups.reqs[0].OldUserInfo.Nickname)
	require.Equal(t, "Alicia", f.groups.reqs[0].NewUserInfo.Nickname)
	require.Len(t, f.relations.reqs, 1)
	require.Equal(t, "alice", f.relations.reqs[0].UserID)
	require.Equal(t, "Alicia", f.relations.reqs[0].NewUserInfo.Nickname)
}

func TestUpdateUserInfo_CannotRaiseOwnLevel(t *testing.T) {
	f := newUsrFixture(t)
	_, err := f.srv.UpdateUserInfo(usrAs("alice"), &pbuser.UpdateUserInfoReq{UserInfo: &sdkws.UserInfo{UserID: "alice", Nickname: "x", AppMangerLevel: constant.AppNotificationAdmin}})
	require.NoError(t, err)
	require.EqualValues(t, constant.AppOrdinaryUsers, f.store.user("alice").AppMangerLevel)
	_, err = f.srv.GetNotificationAccount(usrAs("alice"), &pbuser.GetNotificationAccountReq{UserID: "alice"})
	require.Equal(t, errs.NoPermissionError, usrCode(t, err))
}

// KNOWN ISSUE, current behavior. The level sent by the user is written to the field app_manager_level, which nothing reads. The stored field
// is app_manger_level. Only this misspelling keeps users from raising their own level. The level must not be written at all; correcting the
// name alone would let every user become a notification account.
func TestKnownIssue_UpdateUserInfoWritesLevelToUnusedField(t *testing.T) {
	f := newUsrFixture(t)
	_, err := f.srv.UpdateUserInfo(usrAs("alice"), &pbuser.UpdateUserInfoReq{UserInfo: &sdkws.UserInfo{UserID: "alice", AppMangerLevel: constant.AppAdmin}})
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"app_manager_level": int32(constant.AppAdmin)}}, f.store.updates)
}

func TestUpdateUserInfoEx_ChangesOnlyGivenFields(t *testing.T) {
	for name, tt := range map[string]struct {
		info *sdkws.UserInfoWithEx
		want model.User
	}{
		"nickname":       {&sdkws.UserInfoWithEx{Nickname: wrapperspb.String("Al")}, model.User{Nickname: "Al", FaceURL: "face-alice", Ex: "ex-alice"}},
		"face":           {&sdkws.UserInfoWithEx{FaceURL: wrapperspb.String("f")}, model.User{Nickname: "Alice", FaceURL: "f", Ex: "ex-alice"}},
		"clear face":     {&sdkws.UserInfoWithEx{FaceURL: wrapperspb.String("")}, model.User{Nickname: "Alice", Ex: "ex-alice"}},
		"ex":             {&sdkws.UserInfoWithEx{Ex: wrapperspb.String("e")}, model.User{Nickname: "Alice", FaceURL: "face-alice", Ex: "e"}},
		"clear ex":       {&sdkws.UserInfoWithEx{Ex: wrapperspb.String("")}, model.User{Nickname: "Alice", FaceURL: "face-alice"}},
		"receive option": {&sdkws.UserInfoWithEx{GlobalRecvMsgOpt: wrapperspb.Int32(2)}, model.User{Nickname: "Alice", FaceURL: "face-alice", Ex: "ex-alice", GlobalRecvMsgOpt: 2}},
		"nothing":        {&sdkws.UserInfoWithEx{}, model.User{Nickname: "Alice", FaceURL: "face-alice", Ex: "ex-alice"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newUsrFixture(t)
			tt.info.UserID = "alice"
			_, err := f.srv.UpdateUserInfoEx(usrAs("alice"), &pbuser.UpdateUserInfoExReq{UserInfo: tt.info})
			require.NoError(t, err)
			got := f.store.user("alice")
			require.Equal(t, tt.want, model.User{Nickname: got.Nickname, FaceURL: got.FaceURL, Ex: got.Ex, GlobalRecvMsgOpt: got.GlobalRecvMsgOpt})
			require.Equal(t, []usrNotice{{constant.UserInfoUpdatedNotification, "alice", "alice"}}, f.notices())
			// Friends and groups show only the nickname and the picture.
			told := tt.info.Nickname != nil || tt.info.FaceURL != nil
			require.Equal(t, told, len(f.groups.reqs) == 1)
			require.Equal(t, told, len(f.relations.reqs) == 1)
		})
	}
}

func TestUpdateUserInfoEx_ByAdminIsSentFromAdmin(t *testing.T) {
	f := newUsrFixture(t)
	_, err := f.srv.UpdateUserInfoEx(usrAs("imAdmin"), &pbuser.UpdateUserInfoExReq{UserInfo: &sdkws.UserInfoWithEx{UserID: "alice", Nickname: wrapperspb.String("Al")}})
	require.NoError(t, err)
	require.Equal(t, []usrNotice{{constant.UserInfoUpdatedNotification, "imAdmin", "alice"}}, f.notices())
	var tips sdkws.UserInfoUpdatedTips
	f.tips(0, &tips)
	require.Equal(t, "alice", tips.UserID)
}

// KNOWN ISSUE, current behavior. SetGlobalRecvMessageOpt accepts 0 to 2, but the same option is not checked in a profile update.
func TestKnownIssue_ProfileUpdateAcceptsInvalidReceiveOption(t *testing.T) {
	f := newUsrFixture(t)
	req := &pbuser.UpdateUserInfoExReq{UserInfo: &sdkws.UserInfoWithEx{UserID: "alice", GlobalRecvMsgOpt: wrapperspb.Int32(99)}}
	require.NoError(t, checker.Validate(req))
	_, err := f.srv.UpdateUserInfoEx(usrAs("alice"), req)
	require.NoError(t, err)
	require.EqualValues(t, 99, f.store.user("alice").GlobalRecvMsgOpt)
}

// usrUpdates runs a test for the old and the new way to change a profile.
func usrUpdates(t *testing.T, fn func(t *testing.T, before, after string, set func(f *usrFixture, id string) error)) {
	t.Run("UpdateUserInfo", func(t *testing.T) {
		fn(t, cbapi.CallbackBeforeUpdateUserInfoCommand, cbapi.CallbackAfterUpdateUserInfoCommand, func(f *usrFixture, id string) error {
			if !f.srv.config.WebhooksConfig.AfterUpdateUserInfo.Enable { // the queue may be reading it
				f.srv.config.WebhooksConfig.AfterUpdateUserInfo = config.AfterConfig{Enable: true, Timeout: 5}
			}
			_, err := f.srv.UpdateUserInfo(usrAs(id), &pbuser.UpdateUserInfoReq{UserInfo: &sdkws.UserInfo{UserID: id, Nickname: "new", FaceURL: "new", Ex: "new"}})
			return err
		})
	})
	t.Run("UpdateUserInfoEx", func(t *testing.T) {
		fn(t, cbapi.CallbackBeforeUpdateUserInfoExCommand, cbapi.CallbackAfterUpdateUserInfoExCommand, func(f *usrFixture, id string) error {
			if !f.srv.config.WebhooksConfig.AfterUpdateUserInfoEx.Enable { // the queue may be reading it
				f.srv.config.WebhooksConfig.AfterUpdateUserInfoEx = config.AfterConfig{Enable: true, Timeout: 5}
			}
			_, err := f.srv.UpdateUserInfoEx(usrAs(id), &pbuser.UpdateUserInfoExReq{UserInfo: &sdkws.UserInfoWithEx{
				UserID: id, Nickname: wrapperspb.String("new"), FaceURL: wrapperspb.String("new"), Ex: wrapperspb.String("new")}})
			return err
		})
	})
}

func TestUpdateProfile_Failures(t *testing.T) {
	usrUpdates(t, func(t *testing.T, before, after string, set func(f *usrFixture, id string) error) {
		for name, prepare := range map[string]func(f *usrFixture) string{
			"unknown user":     func(f *usrFixture) string { return "ghost" },
			"lookup fails":     func(f *usrFixture) string { f.failOn("cache.Get"); return "alice" },
			"update fails":     func(f *usrFixture) string { f.failOn("user.Update"); return "alice" },
			"cache not erased": func(f *usrFixture) string { f.failOn("cache.Del"); return "alice" },
			"webhook rejects": func(f *usrFixture) string {
				f.srv.config.WebhooksConfig.BeforeUpdateUserInfo = config.BeforeConfig{Enable: true, Timeout: 5}
				f.srv.config.WebhooksConfig.BeforeUpdateUserInfoEx = config.BeforeConfig{Enable: true, Timeout: 5}
				f.replies[before] = usrReject
				return "alice"
			},
		} {
			f := newUsrFixture(t)
			err := set(f, prepare(f))
			require.Error(t, err, name)
			if name == "webhook rejects" {
				require.Equal(t, 5001, usrCode(t, err))
			}
			if name != "cache not erased" {
				require.Equal(t, "Alice", f.store.user("alice").Nickname, name)
			}
			require.Empty(t, f.notices(), name)
			require.Empty(t, f.hook(after), name)
			require.Empty(t, f.groups.reqs, name)
			require.Empty(t, f.relations.reqs, name)
		}
	})
}

func TestUpdateProfile_WebhookCanReplaceFields(t *testing.T) {
	usrUpdates(t, func(t *testing.T, before, _ string, set func(f *usrFixture, id string) error) {
		f := newUsrFixture(t)
		f.srv.config.WebhooksConfig.BeforeUpdateUserInfo = config.BeforeConfig{Enable: true, Timeout: 5}
		f.srv.config.WebhooksConfig.BeforeUpdateUserInfoEx = config.BeforeConfig{Enable: true, Timeout: 5}
		f.replies[before] = `{"nickName":"filtered","ex":"tagged"}`
		require.NoError(t, set(f, "alice"))
		got := f.store.user("alice")
		require.Equal(t, "filtered", got.Nickname)
		require.Equal(t, "new", got.FaceURL, "fields missing from the reply keep the requested value")
		require.Equal(t, "tagged", got.Ex)
		hooks := f.hook(before)
		require.Equal(t, "new", hooks[0]["nickName"])
		require.Equal(t, "new", hooks[0]["faceURL"])
	})
}

// KNOWN ISSUE, current behavior. The update webhooks have a field "ex", but the server never fills it, so the receiver can neither check
// nor record a new value. It must be "new", the value sent by the user.
func TestKnownIssue_ProfileWebhooksOmitEx(t *testing.T) {
	usrUpdates(t, func(t *testing.T, before, after string, set func(f *usrFixture, id string) error) {
		f := newUsrFixture(t)
		f.srv.config.WebhooksConfig.BeforeUpdateUserInfo = config.BeforeConfig{Enable: true, Timeout: 5}
		f.srv.config.WebhooksConfig.BeforeUpdateUserInfoEx = config.BeforeConfig{Enable: true, Timeout: 5}
		require.NoError(t, set(f, "alice"))
		require.Equal(t, "new", f.store.user("alice").Ex)
		for _, command := range []string{before, after} {
			hooks := f.hook(command)
			require.Len(t, hooks, 1)
			require.Empty(t, hooks[0]["ex"])
		}
	})
}

// KNOWN ISSUE, current behavior. If the webhook replies with a field that the user did not change, the server writes through a nil pointer
// and panics. The value from the webhook must be used, as in UpdateUserInfo.
func TestKnownIssue_ProfileWebhookReplyWithOtherFieldPanics(t *testing.T) {
	f := newUsrFixture(t)
	f.srv.config.WebhooksConfig.BeforeUpdateUserInfoEx = config.BeforeConfig{Enable: true, Timeout: 5}
	f.replies[cbapi.CallbackBeforeUpdateUserInfoExCommand] = `{"nickName":"Alice","ex":"checked"}`
	require.Panics(t, func() {
		_, _ = f.srv.UpdateUserInfoEx(usrAs("alice"), &pbuser.UpdateUserInfoExReq{UserInfo: &sdkws.UserInfoWithEx{UserID: "alice", Nickname: wrapperspb.String("Al")}})
	})
	require.Equal(t, "Alice", f.store.user("alice").Nickname)
}

func TestUpdateProfile_ReportsWhenGroupsOrFriendsCannotBeTold(t *testing.T) {
	usrUpdates(t, func(t *testing.T, _, _ string, set func(f *usrFixture, id string) error) {
		f := newUsrFixture(t)
		groupErr, friendErr := errors.New("group service down"), errors.New("friend service down")
		f.groups.err, f.relations.err = groupErr, friendErr
		err := set(f, "alice")
		require.ErrorIs(t, err, groupErr)
		require.ErrorIs(t, err, friendErr)
	})
}

// KNOWN ISSUE, current behavior. If friends or groups cannot be told about a new nickname, the user gets an error, but the nickname is stored.
// The retry finds nothing changed and tells nobody, so friends and group members keep the old nickname. The retry must tell them.
func TestKnownIssue_RetryAfterFailureNeverTellsFriendsAndGroups(t *testing.T) {
	usrUpdates(t, func(t *testing.T, _, _ string, set func(f *usrFixture, id string) error) {
		f := newUsrFixture(t)
		f.relations.err = errors.New("friend service down")
		require.Error(t, set(f, "alice"))
		require.Equal(t, "new", f.store.user("alice").Nickname)
		f.relations.err = nil
		require.NoError(t, set(f, "alice"))
		require.Len(t, f.relations.reqs, 1, "only the failed call")
	})
}

func TestGlobalRecvMessageOpt(t *testing.T) {
	f := newUsrFixture(t)
	get := func(id string) (int32, error) {
		resp, err := f.srv.GetGlobalRecvMessageOpt(usrAs("bob"), &pbuser.GetGlobalRecvMessageOptReq{UserID: id})
		return resp.GetGlobalRecvMsgOpt(), err
	}
	for _, opt := range []int32{2, 1, 0} { // back to 0 must be stored too
		_, err := f.srv.SetGlobalRecvMessageOpt(usrAs("alice"), &pbuser.SetGlobalRecvMessageOptReq{UserID: "alice", GlobalRecvMsgOpt: opt})
		require.NoError(t, err)
		got, err := get("alice")
		require.NoError(t, err)
		require.Equal(t, opt, got)
	}
	require.Equal(t, usrNotice{constant.UserInfoUpdatedNotification, "alice", "alice"}, f.notices()[0])
	_, err := get("ghost")
	require.Equal(t, errs.RecordNotFoundError, usrCode(t, err))
}

func TestSetGlobalRecvMessageOpt_Failures(t *testing.T) {
	f := newUsrFixture(t)
	_, err := f.srv.SetGlobalRecvMessageOpt(usrAs("ghost"), &pbuser.SetGlobalRecvMessageOptReq{UserID: "ghost", GlobalRecvMsgOpt: 1})
	require.Equal(t, errs.RecordNotFoundError, usrCode(t, err))
	f.failOn("user.Update")
	_, err = f.srv.SetGlobalRecvMessageOpt(usrAs("alice"), &pbuser.SetGlobalRecvMessageOptReq{UserID: "alice", GlobalRecvMsgOpt: 1})
	require.ErrorIs(t, err, errUsrStorage)
	require.Empty(t, f.notices())
}

func TestAccountCheck(t *testing.T) {
	f := newUsrFixture(t)
	resp, err := f.srv.AccountCheck(usrAs("imAdmin"), &pbuser.AccountCheckReq{CheckUserIDs: []string{"ghost", "alice"}})
	require.NoError(t, err)
	require.Len(t, resp.Results, 2)
	require.Equal(t, "ghost", resp.Results[0].UserID)
	require.EqualValues(t, constant.UnRegistered, resp.Results[0].AccountStatus)
	require.Equal(t, "alice", resp.Results[1].UserID)
	require.EqualValues(t, constant.Registered, resp.Results[1].AccountStatus)
	_, err = f.srv.AccountCheck(usrAs("imAdmin"), &pbuser.AccountCheckReq{CheckUserIDs: []string{"alice", "alice"}})
	require.Equal(t, errs.ArgsError, usrCode(t, err))
	f.failOn("cache.Get")
	_, err = f.srv.AccountCheck(usrAs("imAdmin"), &pbuser.AccountCheckReq{CheckUserIDs: []string{"alice"}})
	require.ErrorIs(t, err, errUsrStorage)
}

func usrIDs(users []*sdkws.UserInfo) (ids []string) {
	for _, u := range users {
		ids = append(ids, u.UserID)
	}
	return ids
}

func TestGetPaginationUsers(t *testing.T) {
	f := newUsrFixture(t)
	for name, tt := range map[string]struct {
		id, nick string
		page     int32
		total    int32
		want     []string
	}{
		"first page":        {"", "", 1, 2, []string{"alice"}},
		"last page":         {"", "", 2, 2, []string{"bob"}},
		"past the end":      {"", "", 3, 2, nil},
		"by ID":             {"ali", "", 1, 1, []string{"alice"}},
		"by nickname":       {"", "Bob", 1, 1, []string{"bob"}},
		"by ID or nickname": {"ali", "Bob", 2, 2, []string{"bob"}},
		"system accounts":   {"notice", "Robot", 1, 0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			resp, err := f.srv.GetPaginationUsers(usrAs("imAdmin"), &pbuser.GetPaginationUsersReq{UserID: tt.id, NickName: tt.nick, Pagination: usrPaging(tt.page, 1)})
			require.NoError(t, err)
			require.Equal(t, tt.total, resp.Total)
			require.Equal(t, tt.want, usrIDs(resp.Users))
		})
	}
	f.failOn("user.Page")
	for _, id := range []string{"", "ali"} {
		_, err := f.srv.GetPaginationUsers(usrAs("imAdmin"), &pbuser.GetPaginationUsersReq{UserID: id, Pagination: usrPaging(1, 1)})
		require.ErrorIs(t, err, errUsrStorage)
	}
}

func TestGetAllUserID(t *testing.T) {
	f := newUsrFixture(t)
	resp, err := f.srv.GetAllUserID(usrAs("imAdmin"), &pbuser.GetAllUserIDReq{Pagination: usrPaging(2, 3)})
	require.NoError(t, err)
	require.EqualValues(t, 5, resp.Total)
	require.Equal(t, []string{"robot", "imAdmin"}, resp.UserIDs)
	f.failOn("user.Page")
	_, err = f.srv.GetAllUserID(usrAs("imAdmin"), &pbuser.GetAllUserIDReq{Pagination: usrPaging(1, 3)})
	require.ErrorIs(t, err, errUsrStorage)
}

func TestUserRegister(t *testing.T) {
	f := newUsrFixture(t)
	f.srv.config.WebhooksConfig.AfterUserRegister = config.AfterConfig{Enable: true, Timeout: 5}
	_, err := f.srv.UserRegister(usrAs("imAdmin"), &pbuser.UserRegisterReq{Users: []*sdkws.UserInfo{
		{UserID: "carol", Nickname: "Carol", FaceURL: "face", Ex: "ex", CreateTime: 1, GlobalRecvMsgOpt: 2, AppMangerLevel: constant.AppOrdinaryUsers}, {UserID: "dave", Nickname: "Dave"},
	}})
	require.NoError(t, err)
	got := f.store.user("carol")
	require.WithinDuration(t, time.Now(), got.CreateTime, time.Minute, "the client cannot choose the time")
	got.CreateTime = time.Time{}
	require.Equal(t, &model.User{UserID: "carol", Nickname: "Carol", FaceURL: "face", Ex: "ex", GlobalRecvMsgOpt: 2, AppMangerLevel: constant.AppOrdinaryUsers}, got)
	require.NotNil(t, f.store.user("dave"))
	hooks := f.hook(cbapi.CallbackAfterUserRegisterCommand)
	require.Len(t, hooks, 1)
	require.Len(t, hooks[0]["users"], 2)
	resp, err := f.srv.AccountCheck(usrAs("imAdmin"), &pbuser.AccountCheckReq{CheckUserIDs: []string{"carol"}})
	require.NoError(t, err)
	require.EqualValues(t, constant.Registered, resp.Results[0].AccountStatus)
}

func TestUserRegister_Rejected(t *testing.T) {
	for name, tt := range map[string]struct {
		ids     []string
		prepare func(f *usrFixture)
		code    int
		err     error
	}{
		"nobody":                    {ids: nil, code: errs.ArgsError},
		"repeated ID":               {ids: []string{"carol", "carol"}, code: errs.ArgsError},
		"empty ID":                  {ids: []string{"carol", ""}, code: errs.ArgsError},
		"colon in ID":               {ids: []string{"carol", "a:b"}, code: errs.ArgsError},
		"registered already":        {ids: []string{"alice"}, code: servererrs.RegisteredAlreadyError},
		"one of them is registered": {ids: []string{"carol", "alice"}, code: servererrs.RegisteredAlreadyError},
		"lookup fails":              {ids: []string{"carol"}, prepare: func(f *usrFixture) { f.failOn("user.Find") }, err: errUsrStorage},
		"storage fails":             {ids: []string{"carol"}, prepare: func(f *usrFixture) { f.failOn("user.Create") }, err: errUsrStorage},
		"webhook rejects": {ids: []string{"carol"}, prepare: func(f *usrFixture) {
			f.srv.config.WebhooksConfig.BeforeUserRegister = config.BeforeConfig{Enable: true, Timeout: 5}
			f.replies[cbapi.CallbackBeforeUserRegisterCommand] = usrReject
		}, code: 5001},
	} {
		t.Run(name, func(t *testing.T) {
			f := newUsrFixture(t)
			f.srv.config.WebhooksConfig.AfterUserRegister = config.AfterConfig{Enable: true, Timeout: 5}
			if tt.prepare != nil {
				tt.prepare(f)
			}
			req := &pbuser.UserRegisterReq{}
			for _, id := range tt.ids {
				req.Users = append(req.Users, &sdkws.UserInfo{UserID: id, Nickname: "n"})
			}
			_, err := f.srv.UserRegister(usrAs("imAdmin"), req)
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.Equal(t, tt.code, usrCode(t, err))
			}
			require.Len(t, f.store.users, 5, "nobody may be registered")
			require.Empty(t, f.hook(cbapi.CallbackAfterUserRegisterCommand))
		})
	}
}

func TestUserRegister_WebhookCanReplaceUsers(t *testing.T) {
	f := newUsrFixture(t)
	f.srv.config.WebhooksConfig.BeforeUserRegister = config.BeforeConfig{Enable: true, Timeout: 5}
	f.replies[cbapi.CallbackBeforeUserRegisterCommand] = `{"users":[{"userID":"dave","nickname":"Dave"}]}`
	_, err := f.srv.UserRegister(usrAs("imAdmin"), &pbuser.UserRegisterReq{Users: []*sdkws.UserInfo{{UserID: "carol", Nickname: "Carol"}}})
	require.NoError(t, err)
	require.Nil(t, f.store.user("carol"))
	require.Equal(t, "Dave", f.store.user("dave").Nickname)
}

// KNOWN ISSUE, current behavior. The users returned by the register webhook skip every check. An ID with a colon, which the server rejects
// because it breaks the Redis keys, is stored. The checks must run on the final list.
func TestKnownIssue_UsersFromRegisterWebhookAreNotChecked(t *testing.T) {
	f := newUsrFixture(t)
	f.srv.config.WebhooksConfig.BeforeUserRegister = config.BeforeConfig{Enable: true, Timeout: 5}
	f.replies[cbapi.CallbackBeforeUserRegisterCommand] = `{"users":[{"userID":"a:b"},{"userID":""}]}`
	_, err := f.srv.UserRegister(usrAs("imAdmin"), &pbuser.UserRegisterReq{Users: []*sdkws.UserInfo{{UserID: "carol", Nickname: "Carol"}}})
	require.NoError(t, err)
	require.NotNil(t, f.store.user("a:b"))
	require.NotNil(t, f.store.user(""))
}

func TestSortQuery(t *testing.T) {
	f := newUsrFixture(t)
	names := map[string]string{"alice": "2", "bob": "1"}
	for asc, want := range map[bool][]string{true: {"bob", "alice"}, false: {"alice", "bob"}} {
		resp, err := f.srv.SortQuery(usrAs("imAdmin"), &pbuser.SortQueryReq{UserIDName: names, Asc: asc})
		require.NoError(t, err)
		require.Equal(t, want, usrIDs(resp.Users))
	}
	f.failOn("user.Sort")
	_, err := f.srv.SortQuery(usrAs("imAdmin"), &pbuser.SortQueryReq{UserIDName: names})
	require.ErrorIs(t, err, errUsrStorage)
}

func TestUserRegisterCount(t *testing.T) {
	f := newUsrFixture(t)
	start := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC)
	resp, err := f.srv.UserRegisterCount(usrAs("imAdmin"), &pbuser.UserRegisterCountReq{Start: start.UnixMilli(), End: end.UnixMilli()})
	require.NoError(t, err)
	require.EqualValues(t, 5, resp.Total)
	require.EqualValues(t, 1, resp.Before)
	require.Equal(t, map[string]int64{"2024-01-02": 2}, resp.Count)

	_, err = f.srv.UserRegisterCount(usrAs("imAdmin"), &pbuser.UserRegisterCountReq{Start: 2, End: 1})
	require.Equal(t, errs.ArgsError, usrCode(t, err))
	resp, err = f.srv.UserRegisterCount(usrAs("imAdmin"), &pbuser.UserRegisterCountReq{Start: 1, End: 1})
	require.NoError(t, err)
	require.Empty(t, resp.Count)
	for _, op := range []string{"user.CountRange", "user.Count"} {
		f.failOn(op)
		_, err = f.srv.UserRegisterCount(usrAs("imAdmin"), &pbuser.UserRegisterCountReq{Start: 1, End: 2})
		require.ErrorIs(t, err, errUsrStorage, op)
	}
}
