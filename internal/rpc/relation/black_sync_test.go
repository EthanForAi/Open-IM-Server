package relation

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	cbapi "github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/util/hashutil"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mq/memamq"
)

// newRelDeadWebhook returns a client for a server that refuses connections.
func newRelDeadWebhook() *webhook.Client {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	return webhook.NewWebhookClient(srv.URL, memamq.NewMemoryQueue(1, 1))
}

func TestAddBlack(t *testing.T) {
	f := newRelFixture(t)
	f.mutual("alice", "bob")
	isBlack := func() *relation.IsBlackResp {
		resp, err := f.srv.IsBlack(relAs("alice"), &relation.IsBlackReq{UserID1: "alice", UserID2: "bob"})
		require.NoError(t, err)
		return resp
	}
	require.False(t, isBlack().InUser1Blacks)
	_, err := f.srv.AddBlack(relAs("alice"), &relation.AddBlackReq{OwnerUserID: "alice", BlackUserID: "bob", Ex: "spam"})
	require.NoError(t, err)
	require.Len(t, f.store.blacks, 1)
	got := f.store.blacks[0]
	require.Equal(t, "alice", got.OwnerUserID)
	require.Equal(t, "bob", got.BlockUserID)
	require.Equal(t, "alice", got.OperatorUserID)
	require.Equal(t, "spam", got.Ex)
	require.WithinDuration(t, time.Now(), got.CreateTime, time.Minute)
	require.True(t, isBlack().InUser1Blacks, "the cached blacklist is stale")
	require.False(t, isBlack().InUser2Blacks, "blocking works in one direction")
	require.NotNil(t, f.store.friend("alice", "bob"), "blocking does not end the friendship")
	require.Equal(t, []relNotice{{constant.BlackAddedNotification, "alice", "bob"}}, f.notices())
	var tips sdkws.BlackAddedTips
	f.tips(0, &tips)
	require.Equal(t, "alice", tips.FromToUserID.FromUserID)
	require.Equal(t, "bob", tips.FromToUserID.ToUserID)
}

func TestAddBlack_Rejected(t *testing.T) {
	for name, tt := range map[string]struct {
		target  string
		prepare func(f *relFixture)
		code    int
		err     error
	}{
		"unknown user":      {target: "ghost", code: errs.RecordNotFoundError},
		"self":              {target: "alice", code: errs.RecordNotFoundError},
		"already blocked":   {target: "carol", code: errs.DuplicateKeyError},
		"user service down": {target: "bob", prepare: func(f *relFixture) { f.users.err = errRelStorage }, err: errRelStorage},
		"storage fails":     {target: "bob", prepare: func(f *relFixture) { f.failOn("black.Create") }, err: errRelStorage},
		"webhook rejects": {target: "bob", prepare: func(f *relFixture) {
			f.srv.config.WebhooksConfig.BeforeAddBlack = config.BeforeConfig{Enable: true, Timeout: 5}
			f.replies[cbapi.CallbackBeforeAddBlackCommand] = relReject
		}, code: 5001},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.block("alice", "carol")
			if tt.prepare != nil {
				tt.prepare(f)
			}
			_, err := f.srv.AddBlack(relAs("alice"), &relation.AddBlackReq{OwnerUserID: "alice", BlackUserID: tt.target})
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.Equal(t, tt.code, relCode(t, err))
			}
			require.Len(t, f.store.blacks, 1)
			require.Empty(t, f.notices())
		})
	}
}

func TestAddBlack_WebhookReceivesBothUsers(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.BeforeAddBlack = config.BeforeConfig{Enable: true, Timeout: 5}
	_, err := f.srv.AddBlack(relAs("alice"), &relation.AddBlackReq{OwnerUserID: "alice", BlackUserID: "bob"})
	require.NoError(t, err)
	hooks := f.hook(cbapi.CallbackBeforeAddBlackCommand)
	require.Len(t, hooks, 1)
	require.Equal(t, "alice", hooks[0]["ownerUserID"])
	require.Equal(t, "bob", hooks[0]["blackUserID"])
}

func TestRemoveBlack(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.AfterRemoveBlack = config.AfterConfig{Enable: true, Timeout: 5}
	f.block("alice", "bob", "carol")
	f.block("bob", "alice")
	blocked := func() bool {
		resp, err := f.srv.IsBlack(relAs("alice"), &relation.IsBlackReq{UserID1: "alice", UserID2: "bob"})
		require.NoError(t, err)
		require.True(t, resp.InUser2Blacks, "bob still blocks alice")
		return resp.InUser1Blacks
	}
	require.True(t, blocked())
	for range 2 { // removing twice is harmless
		_, err := f.srv.RemoveBlack(relAs("alice"), &relation.RemoveBlackReq{OwnerUserID: "alice", BlackUserID: "bob"})
		require.NoError(t, err)
		require.False(t, blocked())
	}
	require.Len(t, f.store.blacks, 2)
	require.Equal(t, relNotice{constant.BlackDeletedNotification, "alice", "bob"}, f.notices()[0])
	hooks := f.hook(cbapi.CallbackAfterRemoveBlackCommand)
	require.Equal(t, "bob", hooks[0]["blackUserID"])
}

func TestRemoveBlack_StorageFailure(t *testing.T) {
	for _, op := range []string{"black.Delete", "cache.Del"} {
		f := newRelFixture(t)
		f.srv.config.WebhooksConfig.AfterRemoveBlack = config.AfterConfig{Enable: true, Timeout: 5}
		f.block("alice", "bob")
		f.failOn(op)
		_, err := f.srv.RemoveBlack(relAs("alice"), &relation.RemoveBlackReq{OwnerUserID: "alice", BlackUserID: "bob"})
		require.ErrorIs(t, err, errRelStorage)
		require.Empty(t, f.notices())
		require.Empty(t, f.hooks)
	}
}

func TestGetPaginationBlacks(t *testing.T) {
	f := newRelFixture(t)
	f.block("alice", "bob", "carol", "dave")
	f.block("bob", "alice")
	for page, want := range map[int32][]string{1: {"bob", "carol"}, 2: {"dave"}, 3: nil} {
		resp, err := f.srv.GetPaginationBlacks(relAs("alice"), &relation.GetPaginationBlacksReq{UserID: "alice", Pagination: relPaging(page, 2)})
		require.NoError(t, err)
		require.EqualValues(t, 3, resp.Total)
		var got []string
		for _, b := range resp.Blacks {
			got = append(got, b.BlackUserInfo.UserID)
			require.Equal(t, "nick-"+b.BlackUserInfo.UserID, b.BlackUserInfo.Nickname)
			require.Equal(t, "why", b.Ex)
		}
		require.Equal(t, want, got)
	}
}

func TestGetSpecifiedBlacks(t *testing.T) {
	f := newRelFixture(t)
	f.block("alice", "bob", "carol")
	get := func(ids ...string) (*relation.GetSpecifiedBlacksResp, error) {
		return f.srv.GetSpecifiedBlacks(relAs("alice"), &relation.GetSpecifiedBlacksReq{OwnerUserID: "alice", UserIDList: ids})
	}
	resp, err := get("carol", "dave", "bob")
	require.NoError(t, err)
	require.EqualValues(t, 2, resp.Total)
	require.Equal(t, "carol", resp.Blacks[0].BlackUserInfo.UserID)
	require.Equal(t, "bob", resp.Blacks[1].BlackUserInfo.UserID)
	require.Equal(t, "alice", resp.Blacks[0].OwnerUserID)
	resp, err = get("dave")
	require.NoError(t, err)
	require.Zero(t, resp.Total)
	for _, ids := range [][]string{nil, {"bob", "bob"}} {
		_, err = get(ids...)
		require.Equal(t, errs.ArgsError, relCode(t, err))
	}
}

func TestGetFullFriendUserIDs(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob", "carol")
	ids := []string{"bob", "carol"}
	version := f.store.version("alice")
	resp, err := f.srv.GetFullFriendUserIDs(relAs("alice"), &relation.GetFullFriendUserIDsReq{UserID: "alice", IdHash: 1})
	require.NoError(t, err)
	require.False(t, resp.Equal)
	require.Equal(t, ids, resp.UserIDs)
	require.EqualValues(t, version.Version, resp.Version)
	require.Equal(t, version.ID.Hex(), resp.VersionID)

	resp, err = f.srv.GetFullFriendUserIDs(relAs("alice"), &relation.GetFullFriendUserIDsReq{UserID: "alice", IdHash: hashutil.IdHash(ids)})
	require.NoError(t, err)
	require.True(t, resp.Equal)
	require.Empty(t, resp.UserIDs, "the client already has the list")

	resp, err = f.srv.GetFullFriendUserIDs(relAs("bob"), &relation.GetFullFriendUserIDsReq{UserID: "bob"})
	require.NoError(t, err)
	require.True(t, resp.Equal, "no friends on either side")
}

func (f *relFixture) sync(id string, version uint64) *relation.GetIncrementalFriendsResp {
	f.t.Helper()
	resp, err := f.srv.GetIncrementalFriends(relAs("alice"), &relation.GetIncrementalFriendsReq{UserID: "alice", VersionID: id, Version: version})
	require.NoError(f.t, err)
	return resp
}

func relFriendIDs(infos []*sdkws.FriendInfo) (ids []string) {
	for _, info := range infos {
		ids = append(ids, info.FriendUser.UserID)
	}
	return ids
}

func TestGetIncrementalFriends(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob", "carol")
	first := f.sync("", 0)
	require.True(t, first.Full, "a new client has to fetch the whole list")
	require.EqualValues(t, 2, first.Version)
	require.NotEmpty(t, first.VersionID)

	same := f.sync(first.VersionID, first.Version)
	require.False(t, same.Full)
	require.Empty(t, same.Insert)
	require.Empty(t, same.Update)
	require.Empty(t, same.Delete)

	require.NoError(t, f.srv.db.BecomeFriends(relAs("alice"), "alice", []string{"dave"}, constant.BecomeFriendByImport))
	_, err := f.srv.SetFriendRemark(relAs("alice"), &relation.SetFriendRemarkReq{OwnerUserID: "alice", FriendUserID: "bob", Remark: "boss"})
	require.NoError(t, err)
	_, err = f.srv.DeleteFriend(relAs("alice"), &relation.DeleteFriendReq{OwnerUserID: "alice", FriendUserID: "carol"})
	require.NoError(t, err)

	next := f.sync(first.VersionID, first.Version)
	require.False(t, next.Full)
	require.EqualValues(t, 5, next.Version)
	require.Equal(t, []string{"dave"}, relFriendIDs(next.Insert))
	require.Equal(t, []string{"bob"}, relFriendIDs(next.Update))
	require.Equal(t, "boss", next.Update[0].Remark)
	require.Equal(t, []string{"carol"}, next.Delete)
	require.Zero(t, next.SortVersion)
}

func TestGetIncrementalFriends_PinningChangesSortVersion(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob")
	first := f.sync("", 0)
	_, err := f.srv.UpdateFriends(relAs("alice"), &relation.UpdateFriendsReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob"}, IsPinned: wrapperspb.Bool(true)})
	require.NoError(t, err)
	next := f.sync(first.VersionID, first.Version)
	require.False(t, next.Full)
	require.EqualValues(t, 2, next.SortVersion)
	require.Equal(t, []string{"bob"}, relFriendIDs(next.Update), "the sort marker is not a friend")
}

func TestGetIncrementalFriends_FallsBackToFullSync(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob", "carol")
	first := f.sync("", 0)
	for name, tt := range map[string]struct {
		id      string
		version uint64
	}{
		"other version ID":        {"65a000000000000000000001", 1},
		"malformed version ID":    {"nonsense", 1},
		"version 0":               {first.VersionID, 0},
		"client is ahead of time": {first.VersionID, 99},
	} {
		require.True(t, f.sync(tt.id, tt.version).Full, name)
	}
}

func TestGetIncrementalFriends_TooManyChanges(t *testing.T) {
	for changes, full := range map[int]bool{200: false, 201: true} {
		f := newRelFixture(t)
		f.befriend("alice", "bob")
		first := f.sync("", 0)
		for i := range changes {
			id := fmt.Sprintf("user%d", i)
			f.users.ids = append(f.users.ids, id)
			require.NoError(t, f.srv.db.OwnerIncrVersion(relAs("alice"), "alice", []string{id}, model.VersionStateDelete))
		}
		resp := f.sync(first.VersionID, first.Version)
		require.Equal(t, full, resp.Full, "%d changes", changes)
		if !full {
			require.Len(t, resp.Delete, changes)
		}
	}
}

func TestGetIncrementalFriends_StorageFailure(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob")
	first := f.sync("", 0)
	f.befriend("alice", "carol")
	delete(f.store.versionCache, "alice")
	for _, op := range []string{"friend.FindIncrVersion", "friend.Find"} {
		f.failOn(op)
		_, err := f.srv.GetIncrementalFriends(relAs("alice"), &relation.GetIncrementalFriendsReq{UserID: "alice", VersionID: first.VersionID, Version: first.Version})
		require.ErrorIs(t, err, errRelStorage, op)
		delete(f.store.fail, op)
	}
}

func TestNotificationUserInfoUpdate_UpdatesFriends(t *testing.T) {
	f := newRelFixture(t)
	f.mutual("alice", "bob")
	f.mutual("alice", "carol")
	before := f.store.version("bob").Version
	ctx, cancel := context.WithCancel(relAs("alice"))
	_, err := f.srv.NotificationUserInfoUpdate(ctx, &relation.NotificationUserInfoUpdateReq{UserID: "alice"})
	require.NoError(t, err)
	cancel() // the work goes on after the request ended
	require.ElementsMatch(t, []relNotice{
		{constant.FriendInfoUpdatedNotification, "alice", "bob"},
		{constant.FriendInfoUpdatedNotification, "alice", "carol"},
	}, f.notices())
	var tips sdkws.UserInfoUpdatedTips
	f.tips(0, &tips)
	require.Equal(t, "alice", tips.UserID)
	log := f.store.version("bob")
	require.Equal(t, before+1, log.Version, "bob's friend list must get a new version")
	require.Equal(t, "alice", log.Logs[len(log.Logs)-1].EID)
	require.EqualValues(t, model.VersionStateUpdate, log.Logs[len(log.Logs)-1].State)
}

func TestNotificationUserInfoUpdate_Failures(t *testing.T) {
	t.Run("no friends", func(t *testing.T) {
		f := newRelFixture(t)
		_, err := f.srv.NotificationUserInfoUpdate(relAs("alice"), &relation.NotificationUserInfoUpdateReq{UserID: "alice"})
		require.NoError(t, err)
		require.Empty(t, f.notices())
	})
	t.Run("friend list unavailable", func(t *testing.T) {
		f := newRelFixture(t)
		f.failOn("cache.GetFriendIDs:alice")
		_, err := f.srv.NotificationUserInfoUpdate(relAs("alice"), &relation.NotificationUserInfoUpdateReq{UserID: "alice"})
		require.ErrorIs(t, err, errRelStorage)
	})
	t.Run("one friend fails", func(t *testing.T) {
		f := newRelFixture(t)
		f.mutual("alice", "bob")
		f.mutual("alice", "carol")
		before := f.store.version("carol").Version
		f.failOn("friend.IncrVersion:bob")
		_, err := f.srv.NotificationUserInfoUpdate(relAs("alice"), &relation.NotificationUserInfoUpdateReq{UserID: "alice"})
		require.NoError(t, err)
		require.Len(t, f.notices(), 2)
		require.Equal(t, before+1, f.store.version("carol").Version, "the other friends must still be updated")
	})
}

// KNOWN ISSUE, current behavior. After alice deletes bob, bob still has alice in his list, but the update goes to the users in alice's list
// only. Bob keeps seeing her old nickname and picture. The users who have alice as a friend must be updated; FindFriendUserID returns
// them and is not used anywhere.
func TestKnownIssue_ProfileChangeDoesNotReachOneSidedFriend(t *testing.T) {
	f := newRelFixture(t)
	f.mutual("alice", "bob")
	_, err := f.srv.DeleteFriend(relAs("alice"), &relation.DeleteFriendReq{OwnerUserID: "alice", FriendUserID: "bob"})
	require.NoError(t, err)
	before := f.store.version("bob").Version
	_, err = f.srv.NotificationUserInfoUpdate(relAs("alice"), &relation.NotificationUserInfoUpdateReq{UserID: "alice"})
	require.NoError(t, err)
	require.Equal(t, []relNotice{{constant.FriendDeletedNotification, "alice", "bob"}}, f.notices())
	require.NotNil(t, f.store.friend("bob", "alice"))
	require.Equal(t, before, f.store.version("bob").Version)
}

func TestFriendNotification_SkippedWhenRequestCannotBeRead(t *testing.T) {
	req := &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob"}
	apply := &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: "bob"}
	for name, prepare := range map[string]func(f *relFixture){
		"no database":         func(f *relFixture) { f.srv.notificationSender.db = nil },
		"request missing":     func(f *relFixture) {},
		"only the other way":  func(f *relFixture) { f.apply("bob", "alice", 0, 1000) },
		"storage unavailable": func(f *relFixture) { f.failOn("request.FindBoth") },
		"users unavailable":   func(f *relFixture) { f.apply("alice", "bob", 0, 1000); f.users.err = errRelStorage },
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			prepare(f)
			f.srv.notificationSender.FriendApplicationAddNotification(relAs("alice"), apply)
			f.srv.notificationSender.FriendApplicationAgreedNotification(relAs("bob"), req, true)
			f.srv.notificationSender.FriendApplicationRefusedNotification(relAs("bob"), req)
			require.Empty(t, f.notices())
		})
	}
}

func TestWithDBFunc_ConvertsUsersAndReportsErrors(t *testing.T) {
	sender := &FriendNotificationSender{}
	WithDBFunc(func(_ context.Context, ids []string) ([]*model.User, error) {
		if len(ids) == 0 {
			return nil, errRelStorage
		}
		return []*model.User{{UserID: ids[0], Nickname: "nick"}}, nil
	})(sender)
	users, err := sender.getCommonUserMap(context.Background(), []string{"alice"})
	require.NoError(t, err)
	require.Equal(t, "nick", users["alice"].GetNickname())
	_, err = sender.getCommonUserMap(context.Background(), nil)
	require.ErrorIs(t, err, errRelStorage)
}
