package user

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/constant"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
)

func TestUserCommands(t *testing.T) {
	f := newUsrFixture(t)
	add := func(id string, kind int32, uuid, value string) {
		_, err := f.srv.ProcessUserCommandAdd(usrAs(id), &pbuser.ProcessUserCommandAddReq{UserID: id, Type: kind, Uuid: uuid, Value: wrapperspb.String(value)})
		require.NoError(t, err)
	}
	add("alice", 1, "a", "one")
	add("alice", 1, "b", "two")
	add("alice", 2, "a", "three")
	add("bob", 1, "a", "bob's")

	resp, err := f.srv.ProcessUserCommandGet(usrAs("alice"), &pbuser.ProcessUserCommandGetReq{UserID: "alice", Type: 1})
	require.NoError(t, err)
	require.Len(t, resp.CommandResp, 2)
	require.Equal(t, "a", resp.CommandResp[0].Uuid)
	require.Equal(t, "one", resp.CommandResp[0].Value)
	require.EqualValues(t, 1, resp.CommandResp[0].Type)
	require.EqualValues(t, 100, resp.CommandResp[0].CreateTime)

	_, err = f.srv.ProcessUserCommandUpdate(usrAs("alice"), &pbuser.ProcessUserCommandUpdateReq{UserID: "alice", Type: 1, Uuid: "a", Ex: wrapperspb.String("note")})
	require.NoError(t, err)
	require.Equal(t, usrCommand{"alice", 1, "a", "one", "note"}, f.store.commands[0], "the value was not part of the update")
	_, err = f.srv.ProcessUserCommandUpdate(usrAs("alice"), &pbuser.ProcessUserCommandUpdateReq{UserID: "alice", Type: 1, Uuid: "a", Value: wrapperspb.String("")})
	require.NoError(t, err)
	require.Equal(t, usrCommand{"alice", 1, "a", "", "note"}, f.store.commands[0])

	_, err = f.srv.ProcessUserCommandDelete(usrAs("alice"), &pbuser.ProcessUserCommandDeleteReq{UserID: "alice", Type: 1, Uuid: "a"})
	require.NoError(t, err)
	all, err := f.srv.ProcessUserCommandGetAll(usrAs("alice"), &pbuser.ProcessUserCommandGetAllReq{UserID: "alice"})
	require.NoError(t, err)
	require.Len(t, all.CommandResp, 2)
	require.Equal(t, "two", all.CommandResp[0].Value)
	require.Equal(t, "three", all.CommandResp[1].Value)
	require.EqualValues(t, 2, all.CommandResp[1].Type)

	require.Equal(t, []usrNotice{
		{constant.UserCommandAddNotification, "alice", "alice"}, {constant.UserCommandAddNotification, "alice", "alice"},
		{constant.UserCommandAddNotification, "alice", "alice"}, {constant.UserCommandAddNotification, "bob", "bob"},
		{constant.UserCommandUpdateNotification, "alice", "alice"}, {constant.UserCommandUpdateNotification, "alice", "alice"},
		{constant.UserCommandDeleteNotification, "alice", "alice"},
	}, f.notices())
}

func TestUserCommands_Failures(t *testing.T) {
	f := newUsrFixture(t)
	_, err := f.srv.ProcessUserCommandDelete(usrAs("alice"), &pbuser.ProcessUserCommandDeleteReq{UserID: "alice", Type: 1, Uuid: "missing"})
	require.Equal(t, errs.RecordNotFoundError, usrCode(t, err))
	_, err = f.srv.ProcessUserCommandUpdate(usrAs("alice"), &pbuser.ProcessUserCommandUpdateReq{UserID: "alice", Type: 1, Uuid: "missing", Value: wrapperspb.String("v")})
	require.Equal(t, errs.RecordNotFoundError, usrCode(t, err))
	empty, err := f.srv.ProcessUserCommandGet(usrAs("alice"), &pbuser.ProcessUserCommandGetReq{UserID: "alice", Type: 1})
	require.NoError(t, err)
	require.Empty(t, empty.CommandResp)
	f.failOn("command")
	_, err = f.srv.ProcessUserCommandAdd(usrAs("alice"), &pbuser.ProcessUserCommandAddReq{UserID: "alice", Type: 1, Uuid: "a"})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.ProcessUserCommandGet(usrAs("alice"), &pbuser.ProcessUserCommandGetReq{UserID: "alice", Type: 1})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.ProcessUserCommandGetAll(usrAs("alice"), &pbuser.ProcessUserCommandGetAllReq{UserID: "alice"})
	require.ErrorIs(t, err, errUsrStorage)
	require.Empty(t, f.notices())
}

// KNOWN ISSUE, current behavior. ProcessUserCommandAdd assigns ex to value: the value sent by the user is lost and ex is never stored.
// The stored command must have the value "value" and the ex "ex".
func TestKnownIssue_AddUserCommandExOverwritesValue(t *testing.T) {
	f := newUsrFixture(t)
	_, err := f.srv.ProcessUserCommandAdd(usrAs("alice"), &pbuser.ProcessUserCommandAddReq{
		UserID: "alice", Type: 1, Uuid: "a", Value: wrapperspb.String("value"), Ex: wrapperspb.String("ex")})
	require.NoError(t, err)
	require.Equal(t, []usrCommand{{"alice", 1, "a", "ex", ""}}, f.store.commands)
}

func TestAddNotificationAccount(t *testing.T) {
	f := newUsrFixture(t)
	for _, level := range []int32{constant.AppNotificationAdmin, constant.AppRobotAdmin} {
		resp, err := f.srv.AddNotificationAccount(usrAs("imAdmin"), &pbuser.AddNotificationAccountReq{NickName: "News", FaceURL: "face", AppMangerLevel: level})
		require.NoError(t, err)
		require.Regexp(t, regexp.MustCompile(`^[1-9][0-9]{9}$`), resp.UserID)
		require.Equal(t, "News", resp.NickName)
		require.Equal(t, "face", resp.FaceURL)
		require.Equal(t, level, resp.AppMangerLevel)
		got := f.store.user(resp.UserID)
		require.Equal(t, "News", got.Nickname)
		require.Equal(t, level, got.AppMangerLevel)
	}
	resp, err := f.srv.AddNotificationAccount(usrAs("imAdmin"), &pbuser.AddNotificationAccountReq{UserID: "news", NickName: "News", AppMangerLevel: constant.AppNotificationAdmin})
	require.NoError(t, err)
	require.Equal(t, "news", resp.UserID)
}

func TestAddNotificationAccount_Rejected(t *testing.T) {
	for name, tt := range map[string]struct {
		id    string
		level int32
		code  int
	}{
		"ID in use":      {"alice", constant.AppNotificationAdmin, errs.ArgsError},
		"ordinary level": {"news", constant.AppOrdinaryUsers, errs.ArgsError},
		"admin level":    {"news", constant.AppAdmin, errs.ArgsError},
	} {
		f := newUsrFixture(t)
		_, err := f.srv.AddNotificationAccount(usrAs("imAdmin"), &pbuser.AddNotificationAccountReq{UserID: tt.id, NickName: "News", AppMangerLevel: tt.level})
		require.Equal(t, tt.code, usrCode(t, err), name)
		require.Len(t, f.store.users, 5, name)
	}
	f := newUsrFixture(t)
	f.store.allTaken = true // no generated ID is free
	_, err := f.srv.AddNotificationAccount(usrAs("imAdmin"), &pbuser.AddNotificationAccountReq{NickName: "News", AppMangerLevel: constant.AppNotificationAdmin})
	require.Equal(t, errs.ServerInternalError, usrCode(t, err))
	require.Len(t, f.store.users, 5)
	f = newUsrFixture(t)
	f.failOn("user.Create")
	_, err = f.srv.AddNotificationAccount(usrAs("imAdmin"), &pbuser.AddNotificationAccountReq{NickName: "News", AppMangerLevel: constant.AppNotificationAdmin})
	require.ErrorIs(t, err, errUsrStorage)
}

// KNOWN ISSUE, current behavior. Every lookup error counts as "this ID is free", so when the lookup fails the server goes on and creates the
// account. Only "not found" means free; any other error must be returned.
func TestKnownIssue_AddNotificationAccountIgnoresLookupFailure(t *testing.T) {
	f := newUsrFixture(t)
	f.failOn("cache.Get")
	_, err := f.srv.AddNotificationAccount(usrAs("imAdmin"), &pbuser.AddNotificationAccountReq{UserID: "news", NickName: "News", AppMangerLevel: constant.AppNotificationAdmin})
	require.NoError(t, err)
	require.NotNil(t, f.store.user("news"))
}

func TestUpdateNotificationAccountInfo(t *testing.T) {
	for name, tt := range map[string]struct {
		req        *pbuser.UpdateNotificationAccountInfoReq
		nick, face string
	}{
		"nickname": {&pbuser.UpdateNotificationAccountInfoReq{NickName: "News"}, "News", "face-notice"},
		"face":     {&pbuser.UpdateNotificationAccountInfoReq{FaceURL: "f"}, "Notice", "f"},
		"both":     {&pbuser.UpdateNotificationAccountInfoReq{NickName: "News", FaceURL: "f"}, "News", "f"},
	} {
		f := newUsrFixture(t)
		tt.req.UserID = "notice"
		_, err := f.srv.UpdateNotificationAccountInfo(usrAs("imAdmin"), tt.req)
		require.NoError(t, err)
		require.Equal(t, tt.nick, f.store.user("notice").Nickname, name)
		require.Equal(t, tt.face, f.store.user("notice").FaceURL, name)
	}
	f := newUsrFixture(t)
	_, err := f.srv.UpdateNotificationAccountInfo(usrAs("imAdmin"), &pbuser.UpdateNotificationAccountInfoReq{UserID: "ghost", NickName: "x"})
	require.Equal(t, errs.ArgsError, usrCode(t, err))
	f.failOn("user.Update")
	_, err = f.srv.UpdateNotificationAccountInfo(usrAs("imAdmin"), &pbuser.UpdateNotificationAccountInfoReq{UserID: "notice", NickName: "x"})
	require.ErrorIs(t, err, errUsrStorage)
}

func TestSearchNotificationAccount(t *testing.T) {
	level := func(n int32) *int32 { return &n }
	for name, tt := range map[string]struct {
		keyword string
		level   *int32
		page    int32
		total   int64
		want    []string
	}{
		"everything":                    {"", nil, 1, 2, []string{"notice"}},
		"second page":                   {"", nil, 2, 2, []string{"robot"}},
		"past the end":                  {"", nil, 3, 2, nil},
		"by level":                      {"", level(constant.AppRobotAdmin), 1, 1, []string{"robot"}},
		"ordinary level":                {"", level(constant.AppOrdinaryUsers), 1, 0, nil},
		"by ID":                         {"robot", nil, 1, 1, []string{"robot"}},
		"by nickname":                   {"Notice", nil, 1, 1, []string{"notice"}},
		"by ID, other level":            {"robot", level(constant.AppNotificationAdmin), 1, 0, nil},
		"by nickname and level":         {"Notice", level(constant.AppNotificationAdmin), 1, 1, []string{"notice"}},
		"ordinary user":                 {"alice", nil, 1, 0, nil},
		"administrators are not listed": {"imAdmin", nil, 1, 0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			f := newUsrFixture(t)
			f.store.users[4].AppMangerLevel = constant.AppNotificationAdmin // imAdmin has to be left out by ID
			resp, err := f.srv.SearchNotificationAccount(usrAs("imAdmin"), &pbuser.SearchNotificationAccountReq{Keyword: tt.keyword, AppManagerLevel: tt.level, Pagination: usrPaging(tt.page, 1)})
			require.NoError(t, err)
			require.Equal(t, tt.total, resp.Total)
			var got []string
			for _, a := range resp.NotificationAccounts {
				got = append(got, a.UserID)
				require.NotEmpty(t, a.NickName)
				require.GreaterOrEqual(t, a.AppMangerLevel, int32(constant.AppNotificationAdmin))
			}
			require.Equal(t, tt.want, got)
		})
	}
}

func TestSearchNotificationAccount_StorageFailure(t *testing.T) {
	level := int32(constant.AppNotificationAdmin)
	for op, req := range map[string]*pbuser.SearchNotificationAccountReq{
		"cache.Get":             {Keyword: "x"},
		"user.TakeByNickname":   {Keyword: "x"},
		"user.TakeNotification": {AppManagerLevel: &level},
		"user.TakeGTE":          {},
	} {
		f := newUsrFixture(t)
		f.failOn(op)
		req.Pagination = usrPaging(1, 1)
		_, err := f.srv.SearchNotificationAccount(usrAs("imAdmin"), req)
		require.ErrorIs(t, err, errUsrStorage, op)
	}
}

func TestGetNotificationAccount(t *testing.T) {
	f := newUsrFixture(t)
	for _, id := range []string{"notice", "robot", "imAdmin"} {
		resp, err := f.srv.GetNotificationAccount(usrAs("alice"), &pbuser.GetNotificationAccountReq{UserID: id})
		require.NoError(t, err)
		require.Equal(t, id, resp.Account.UserID)
		require.Equal(t, f.store.user(id).Nickname, resp.Account.NickName)
	}
	for id, code := range map[string]int{"": errs.ArgsError, "ghost": servererrs.UserIDNotFoundError, "alice": errs.NoPermissionError, "bob": errs.NoPermissionError} {
		_, err := f.srv.GetNotificationAccount(usrAs("alice"), &pbuser.GetNotificationAccountReq{UserID: id})
		require.Equal(t, code, usrCode(t, err), id)
	}
}

func TestClientConfig(t *testing.T) {
	f := newUsrFixture(t)
	get := func(as, id string) map[string]string {
		resp, err := f.srv.GetUserClientConfig(usrAs(as), &pbuser.GetUserClientConfigReq{UserID: id})
		require.NoError(t, err)
		return resp.Configs
	}
	set := func(id string, cfg map[string]string) {
		_, err := f.srv.SetUserClientConfig(usrAs("imAdmin"), &pbuser.SetUserClientConfigReq{UserID: id, Configs: cfg})
		require.NoError(t, err)
	}
	require.Empty(t, get("alice", "alice"))
	set("alice", map[string]string{"theme": "dark", "lang": "zh"})
	set("", map[string]string{"theme": "light"}) // the default for everybody
	require.Equal(t, map[string]string{"theme": "dark", "lang": "zh"}, get("alice", "alice"), "the cached config is stale")
	require.Equal(t, map[string]string{"theme": "light"}, get("bob", ""), "every user may read the default")
	set("alice", map[string]string{"theme": "blue"})
	require.Equal(t, map[string]string{"theme": "blue", "lang": "zh"}, get("alice", "alice"))

	page, err := f.srv.PageUserClientConfig(usrAs("imAdmin"), &pbuser.PageUserClientConfigReq{UserID: "alice", Pagination: usrPaging(2, 1)})
	require.NoError(t, err)
	require.EqualValues(t, 2, page.Total)
	require.Len(t, page.Configs, 1)
	require.Equal(t, "alice", page.Configs[0].UserID)
	require.Equal(t, "theme", page.Configs[0].Key)
	require.Equal(t, "blue", page.Configs[0].Value)
	page, err = f.srv.PageUserClientConfig(usrAs("imAdmin"), &pbuser.PageUserClientConfigReq{UserID: "alice", Key: "lang", Pagination: usrPaging(1, 10)})
	require.NoError(t, err)
	require.EqualValues(t, 1, page.Total)

	_, err = f.srv.DelUserClientConfig(usrAs("imAdmin"), &pbuser.DelUserClientConfigReq{UserID: "alice", Keys: []string{"theme", "missing"}})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"lang": "zh"}, get("alice", "alice"))
}

func TestClientConfig_Failures(t *testing.T) {
	f := newUsrFixture(t)
	_, err := f.srv.GetUserClientConfig(usrAs("ghost"), &pbuser.GetUserClientConfigReq{UserID: "ghost"})
	require.Error(t, err)
	_, err = f.srv.SetUserClientConfig(usrAs("imAdmin"), &pbuser.SetUserClientConfigReq{UserID: "ghost", Configs: map[string]string{"a": "b"}})
	require.Error(t, err)
	require.Empty(t, f.store.configs)
	f.failOn("config")
	admin := usrAs("imAdmin")
	_, err = f.srv.GetUserClientConfig(admin, &pbuser.GetUserClientConfigReq{})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.SetUserClientConfig(admin, &pbuser.SetUserClientConfigReq{Configs: map[string]string{"a": "b"}})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.DelUserClientConfig(admin, &pbuser.DelUserClientConfigReq{Keys: []string{"a"}})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.PageUserClientConfig(admin, &pbuser.PageUserClientConfigReq{Pagination: usrPaging(1, 1)})
	require.ErrorIs(t, err, errUsrStorage)
}

func TestUserOnlineStatus(t *testing.T) {
	f := newUsrFixture(t)
	status := func() []*pbuser.OnlineStatus {
		resp, err := f.srv.GetUserStatus(usrAs("bob"), &pbuser.GetUserStatusReq{UserIDs: []string{"bob", "alice"}})
		require.NoError(t, err)
		require.Len(t, resp.StatusList, 2)
		require.Equal(t, "bob", resp.StatusList[0].UserID)
		require.EqualValues(t, constant.Offline, resp.StatusList[0].Status)
		require.Empty(t, resp.StatusList[0].PlatformIDs)
		return resp.StatusList
	}
	set := func(platform, state int32) {
		_, err := f.srv.SetUserStatus(usrAs("alice"), &pbuser.SetUserStatusReq{UserID: "alice", PlatformID: platform, Status: state})
		require.NoError(t, err)
	}
	require.EqualValues(t, constant.Offline, status()[1].Status)
	set(constant.IOSPlatformID, constant.Online)
	set(constant.WebPlatformID, constant.Online)
	require.EqualValues(t, constant.Online, status()[1].Status)
	require.Equal(t, []int32{constant.IOSPlatformID, constant.WebPlatformID}, status()[1].PlatformIDs)
	set(constant.IOSPlatformID, 7) // an unknown state changes nothing
	set(constant.IOSPlatformID, constant.Offline)
	require.EqualValues(t, constant.Online, status()[1].Status, "still online on the web")
	set(constant.WebPlatformID, constant.Offline)
	require.EqualValues(t, constant.Offline, status()[1].Status)
}

func TestSetUserOnlineStatus_Batch(t *testing.T) {
	f := newUsrFixture(t)
	set := func(status ...*pbuser.UserOnlineStatus) error {
		_, err := f.srv.SetUserOnlineStatus(usrAs(""), &pbuser.SetUserOnlineStatusReq{Status: status})
		return err
	}
	require.NoError(t, set())
	require.NoError(t, set(&pbuser.UserOnlineStatus{UserID: "alice", Online: []int32{1, 5}}, &pbuser.UserOnlineStatus{UserID: "bob", Online: []int32{2}}))
	require.NoError(t, set(&pbuser.UserOnlineStatus{UserID: "alice", Online: []int32{3}, Offline: []int32{1, 5}}, &pbuser.UserOnlineStatus{UserID: "bob", Offline: []int32{2}}))
	resp, err := f.srv.GetAllOnlineUsers(usrAs(""), &pbuser.GetAllOnlineUsersReq{Cursor: 4})
	require.NoError(t, err)
	require.EqualValues(t, 5, resp.NextCursor)
	got := map[string]*pbuser.OnlineStatus{}
	for _, s := range resp.StatusList {
		got[s.UserID] = s
	}
	require.Len(t, got, 2)
	require.Equal(t, []int32{3}, got["alice"].PlatformIDs)
	require.EqualValues(t, constant.Online, got["alice"].Status)
	require.EqualValues(t, constant.Offline, got["bob"].Status)
}

func TestUserOnlineStatus_StorageFailure(t *testing.T) {
	f := newUsrFixture(t)
	f.failOn("online:alice")
	f.failOn("online:all")
	_, err := f.srv.GetUserStatus(usrAs("bob"), &pbuser.GetUserStatusReq{UserIDs: []string{"bob", "alice"}})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.SetUserStatus(usrAs(""), &pbuser.SetUserStatusReq{UserID: "alice", PlatformID: 1, Status: constant.Online})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.SetUserOnlineStatus(usrAs(""), &pbuser.SetUserOnlineStatusReq{Status: []*pbuser.UserOnlineStatus{{UserID: "alice", Online: []int32{1}}}})
	require.ErrorIs(t, err, errUsrStorage)
	_, err = f.srv.GetAllOnlineUsers(usrAs(""), &pbuser.GetAllOnlineUsersReq{})
	require.ErrorIs(t, err, errUsrStorage)
}

// The subscriptions are kept by the gateway. The two old calls still answer, without doing anything.
func TestStatusSubscription_OldCallsAnswerEmpty(t *testing.T) {
	f := newUsrFixture(t)
	sub, err := f.srv.SubscribeOrCancelUsersStatus(usrAs("alice"), &pbuser.SubscribeOrCancelUsersStatusReq{UserID: "alice", UserIDs: []string{"bob"}, Genre: 1})
	require.NoError(t, err)
	require.Empty(t, sub.StatusList)
	got, err := f.srv.GetSubscribeUsersStatus(usrAs("alice"), &pbuser.GetSubscribeUsersStatusReq{UserID: "alice"})
	require.NoError(t, err)
	require.Empty(t, got.StatusList)
}
