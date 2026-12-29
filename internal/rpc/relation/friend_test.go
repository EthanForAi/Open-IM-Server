package relation

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	cbapi "github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/checker"
	"github.com/openimsdk/tools/errs"
)

// relOwnerCalls lists every RPC that works on one user's data, called for alice. ok tells whether the call may succeed for bob as
// well because he is the other party.
var relOwnerCalls = []struct {
	name       string
	otherParty bool
	call       func(s *friendServer, ctx context.Context) error
}{
	{"ApplyToAddFriend", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.ApplyToAddFriend(ctx, &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: "dave"})
		return err
	}},
	{"RespondFriendApply", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.RespondFriendApply(ctx, &relation.RespondFriendApplyReq{FromUserID: "carol", ToUserID: "alice", HandleResult: constant.FriendResponseAgree})
		return err
	}},
	{"DeleteFriend", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.DeleteFriend(ctx, &relation.DeleteFriendReq{OwnerUserID: "alice", FriendUserID: "bob"})
		return err
	}},
	{"SetFriendRemark", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.SetFriendRemark(ctx, &relation.SetFriendRemarkReq{OwnerUserID: "alice", FriendUserID: "bob", Remark: "x"})
		return err
	}},
	{"UpdateFriends", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.UpdateFriends(ctx, &relation.UpdateFriendsReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob"}, IsPinned: wrapperspb.Bool(true)})
		return err
	}},
	{"GetFriendInfo", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetFriendInfo(ctx, &relation.GetFriendInfoReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob"}})
		return err
	}},
	{"GetDesignatedFriends", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetDesignatedFriends(ctx, &relation.GetDesignatedFriendsReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob"}})
		return err
	}},
	{"GetPaginationFriends", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetPaginationFriends(ctx, &relation.GetPaginationFriendsReq{UserID: "alice", Pagination: relPaging(1, 10)})
		return err
	}},
	{"GetFriendIDs", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetFriendIDs(ctx, &relation.GetFriendIDsReq{UserID: "alice"})
		return err
	}},
	{"GetSpecifiedFriendsInfo", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetSpecifiedFriendsInfo(ctx, &relation.GetSpecifiedFriendsInfoReq{OwnerUserID: "alice", UserIDList: []string{"bob"}})
		return err
	}},
	{"GetPaginationFriendsApplyTo", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetPaginationFriendsApplyTo(ctx, &relation.GetPaginationFriendsApplyToReq{UserID: "alice", Pagination: relPaging(1, 10)})
		return err
	}},
	{"GetPaginationFriendsApplyFrom", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetPaginationFriendsApplyFrom(ctx, &relation.GetPaginationFriendsApplyFromReq{UserID: "alice", Pagination: relPaging(1, 10)})
		return err
	}},
	{"GetSelfUnhandledApplyCount", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetSelfUnhandledApplyCount(ctx, &relation.GetSelfUnhandledApplyCountReq{UserID: "alice"})
		return err
	}},
	{"GetDesignatedFriendsApply", true, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetDesignatedFriendsApply(ctx, &relation.GetDesignatedFriendsApplyReq{FromUserID: "alice", ToUserID: "bob"})
		return err
	}},
	{"IsFriend", true, func(s *friendServer, ctx context.Context) error {
		_, err := s.IsFriend(ctx, &relation.IsFriendReq{UserID1: "alice", UserID2: "bob"})
		return err
	}},
	{"IsBlack", true, func(s *friendServer, ctx context.Context) error {
		_, err := s.IsBlack(ctx, &relation.IsBlackReq{UserID1: "alice", UserID2: "bob"})
		return err
	}},
	{"AddBlack", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.AddBlack(ctx, &relation.AddBlackReq{OwnerUserID: "alice", BlackUserID: "dave"})
		return err
	}},
	{"RemoveBlack", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.RemoveBlack(ctx, &relation.RemoveBlackReq{OwnerUserID: "alice", BlackUserID: "carol"})
		return err
	}},
	{"GetPaginationBlacks", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetPaginationBlacks(ctx, &relation.GetPaginationBlacksReq{UserID: "alice", Pagination: relPaging(1, 10)})
		return err
	}},
	{"GetSpecifiedBlacks", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetSpecifiedBlacks(ctx, &relation.GetSpecifiedBlacksReq{OwnerUserID: "alice", UserIDList: []string{"carol"}})
		return err
	}},
	{"GetFullFriendUserIDs", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetFullFriendUserIDs(ctx, &relation.GetFullFriendUserIDsReq{UserID: "alice"})
		return err
	}},
	{"GetIncrementalFriends", false, func(s *friendServer, ctx context.Context) error {
		_, err := s.GetIncrementalFriends(ctx, &relation.GetIncrementalFriendsReq{UserID: "alice"})
		return err
	}},
}

func newRelAccessFixture(t *testing.T) *relFixture {
	f := newRelFixture(t)
	f.mutual("alice", "bob")
	f.apply("carol", "alice", constant.FriendResponseNotHandle, 1000)
	f.apply("alice", "bob", constant.FriendResponseAgree, 1000)
	f.block("alice", "carol")
	return f
}

func TestRelationAccess_OnlyOwnerOrAdmin(t *testing.T) {
	for _, tt := range relOwnerCalls {
		t.Run(tt.name, func(t *testing.T) {
			for _, ctx := range []context.Context{relAs("alice"), relAs("imAdmin"), authverify.WithTempAdmin(relAs("bob"))} {
				require.NoError(t, tt.call(newRelAccessFixture(t).srv, ctx))
			}
			strangers := map[string]context.Context{"mallory": relAs("mallory"), "not logged in": relAs("")}
			if tt.otherParty {
				require.NoError(t, tt.call(newRelAccessFixture(t).srv, relAs("bob")))
			} else {
				strangers["bob"] = relAs("bob")
			}
			for name, ctx := range strangers {
				f := newRelAccessFixture(t)
				require.Equal(t, errs.NoPermissionError, relCode(t, tt.call(f.srv, ctx)), name)
				require.Empty(t, f.notices(), name)
				require.NotNil(t, f.store.friend("alice", "bob"), name)
				require.Equal(t, "remark-bob", f.store.friend("alice", "bob").Remark, name)
				require.False(t, f.store.friend("alice", "bob").IsPinned, name)
				require.Nil(t, f.store.request("alice", "dave"), name)
				require.Zero(t, f.store.request("carol", "alice").HandleResult, name)
				require.Len(t, f.store.blacks, 1, name)
			}
		})
	}
}

func TestRelation_UnimplementedRPCs(t *testing.T) {
	f := newRelFixture(t)
	for name, call := range map[string]func() error{
		"GetIncrementalBlacks": func() error {
			_, err := f.srv.GetIncrementalBlacks(relAs("alice"), &relation.GetIncrementalBlacksReq{})
			return err
		},
		"GetIncrementalFriendsApplyTo": func() error {
			_, err := f.srv.GetIncrementalFriendsApplyTo(relAs("alice"), &relation.GetIncrementalFriendsApplyToReq{})
			return err
		},
		"GetIncrementalFriendsApplyFrom": func() error {
			_, err := f.srv.GetIncrementalFriendsApplyFrom(relAs("alice"), &relation.GetIncrementalFriendsApplyFromReq{})
			return err
		},
	} {
		require.Equal(t, codes.Unimplemented, status.Code(call()), name)
	}
}

// Requests are validated by the RPC interceptor before they reach the server.
func TestRelationRequestValidation(t *testing.T) {
	ids := func(n int) []string { return make([]string, n) }
	for name, tt := range map[string]struct {
		req any
		ok  bool
	}{
		"apply without recipient":      {&relation.ApplyToAddFriendReq{FromUserID: "a"}, false},
		"apply without sender":         {&relation.ApplyToAddFriendReq{ToUserID: "b"}, false},
		"respond without sender":       {&relation.RespondFriendApplyReq{ToUserID: "b"}, false},
		"delete without friend":        {&relation.DeleteFriendReq{OwnerUserID: "a"}, false},
		"remark without owner":         {&relation.SetFriendRemarkReq{FriendUserID: "b"}, false},
		"import without friends":       {&relation.ImportFriendReq{OwnerUserID: "a"}, false},
		"import 1000 friends":          {&relation.ImportFriendReq{OwnerUserID: "a", FriendUserIDs: ids(1000)}, true},
		"import 1001 friends":          {&relation.ImportFriendReq{OwnerUserID: "a", FriendUserIDs: ids(1001)}, false},
		"update 1000 friends":          {&relation.UpdateFriendsReq{OwnerUserID: "a", FriendUserIDs: ids(1000)}, true},
		"update 1001 friends":          {&relation.UpdateFriendsReq{OwnerUserID: "a", FriendUserIDs: ids(1001)}, false},
		"specified 1000 users":         {&relation.GetSpecifiedFriendsInfoReq{OwnerUserID: "a", UserIDList: ids(1000)}, true},
		"specified 1001 users":         {&relation.GetSpecifiedFriendsInfoReq{OwnerUserID: "a", UserIDList: ids(1001)}, false},
		"friends without pagination":   {&relation.GetPaginationFriendsReq{UserID: "a"}, false},
		"friends page 0":               {&relation.GetPaginationFriendsReq{UserID: "a", Pagination: relPaging(0, 10)}, false},
		"friends page 1":               {&relation.GetPaginationFriendsReq{UserID: "a", Pagination: relPaging(1, 10)}, true},
		"requests to me page 0":        {&relation.GetPaginationFriendsApplyToReq{UserID: "a", Pagination: relPaging(0, 10)}, false},
		"requests from me page 0":      {&relation.GetPaginationFriendsApplyFromReq{UserID: "a", Pagination: relPaging(0, 10)}, false},
		"blacks page -1":               {&relation.GetPaginationBlacksReq{UserID: "a", Pagination: relPaging(-1, 10)}, false},
		"add black without user":       {&relation.AddBlackReq{OwnerUserID: "a"}, false},
		"remove black without owner":   {&relation.RemoveBlackReq{BlackUserID: "b"}, false},
		"is friend without second":     {&relation.IsFriendReq{UserID1: "a"}, false},
		"is black without first":       {&relation.IsBlackReq{UserID2: "b"}, false},
		"friend IDs without user":      {&relation.GetFriendIDsReq{}, false},
		"full friend IDs without user": {&relation.GetFullFriendUserIDsReq{}, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := checker.Validate(tt.req)
			if tt.ok {
				require.NoError(t, err)
			} else {
				require.Equal(t, errs.ArgsError, relCode(t, err))
			}
		})
	}
}

func TestApplyToAddFriend_StoresRequestAndNotifiesRecipient(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.AfterAddFriend = config.AfterConfig{Enable: true, Timeout: 5}
	_, err := f.srv.ApplyToAddFriend(relAs("alice"), &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: "bob", ReqMsg: "hello", Ex: "extra"})
	require.NoError(t, err)

	stored := f.store.request("alice", "bob")
	require.NotNil(t, stored)
	require.Equal(t, "hello", stored.ReqMsg)
	require.Equal(t, "extra", stored.Ex)
	require.EqualValues(t, constant.FriendResponseNotHandle, stored.HandleResult)
	require.WithinDuration(t, time.Now(), stored.CreateTime, time.Minute)
	require.Nil(t, f.store.friend("alice", "bob"), "a request alone must not make them friends")

	require.Equal(t, []relNotice{{constant.FriendApplicationNotification, "alice", "bob"}}, f.notices())
	var tips sdkws.FriendApplicationTips
	f.tips(0, &tips)
	require.Equal(t, "alice", tips.FromToUserID.FromUserID)
	require.Equal(t, "bob", tips.FromToUserID.ToUserID)
	require.Equal(t, "hello", tips.Request.ReqMsg)
	require.Equal(t, "nick-alice", tips.Request.FromNickname)
	require.Equal(t, "nick-bob", tips.Request.ToNickname)

	hooks := f.hook(cbapi.CallbackAfterAddFriendCommand)
	require.Len(t, hooks, 1)
	require.Equal(t, "alice", hooks[0]["fromUserID"])
	require.Equal(t, "bob", hooks[0]["toUserID"])
	require.Equal(t, "hello", hooks[0]["reqMsg"])
}

func TestApplyToAddFriend_Rejected(t *testing.T) {
	apply := func(to string) *relation.ApplyToAddFriendReq {
		return &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: to}
	}
	for name, tt := range map[string]struct {
		prepare func(f *relFixture)
		to      string
		code    int
		err     error
	}{
		"self":                     {to: "alice", code: servererrs.CanNotAddYourselfError},
		"unknown user":             {to: "ghost", code: errs.RecordNotFoundError},
		"already friends":          {to: "bob", prepare: func(f *relFixture) { f.mutual("alice", "bob") }, code: servererrs.RelationshipAlreadyError},
		"user service down":        {to: "bob", prepare: func(f *relFixture) { f.users.err = errRelStorage }, err: errRelStorage},
		"friend list unavailable":  {to: "bob", prepare: func(f *relFixture) { f.failOn("cache.GetFriendIDs:alice") }, err: errRelStorage},
		"peer list unavailable":    {to: "bob", prepare: func(f *relFixture) { f.failOn("cache.GetFriendIDs:bob") }, err: errRelStorage},
		"request lookup fails":     {to: "bob", prepare: func(f *relFixture) { f.failOn("request.Take") }, err: errRelStorage},
		"request cannot be stored": {to: "bob", prepare: func(f *relFixture) { f.failOn("request.Create") }, err: errRelStorage},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.srv.config.WebhooksConfig.AfterAddFriend = config.AfterConfig{Enable: true, Timeout: 5}
			if tt.prepare != nil {
				tt.prepare(f)
			}
			_, err := f.srv.ApplyToAddFriend(relAs("alice"), apply(tt.to))
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.Equal(t, tt.code, relCode(t, err))
			}
			require.Empty(t, f.store.requests)
			require.Empty(t, f.notices())
			require.Empty(t, f.hook(cbapi.CallbackAfterAddFriendCommand))
		})
	}
}

func TestApplyToAddFriend_AllowedWhenOnlyOneSideIsFriend(t *testing.T) {
	for _, owner := range []string{"alice", "bob"} {
		f := newRelFixture(t)
		f.befriend(owner, map[string]string{"alice": "bob", "bob": "alice"}[owner])
		_, err := f.srv.ApplyToAddFriend(relAs("alice"), &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: "bob"})
		require.NoError(t, err)
		require.NotNil(t, f.store.request("alice", "bob"))
	}
}

func TestApplyToAddFriend_AgainReopensHandledRequest(t *testing.T) {
	for _, result := range []int32{constant.FriendResponseNotHandle, constant.FriendResponseRefuse, constant.FriendResponseAgree} {
		f := newRelFixture(t)
		f.apply("alice", "bob", result, 1000)
		f.store.requests[0].HandleMsg = "no"
		_, err := f.srv.ApplyToAddFriend(relAs("alice"), &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: "bob", ReqMsg: "please", Ex: "new"})
		require.NoError(t, err)
		require.Len(t, f.store.requests, 1, "a second request must replace the first")
		got := f.store.request("alice", "bob")
		require.Zero(t, got.HandleResult)
		require.Empty(t, got.HandleMsg)
		require.Equal(t, "please", got.ReqMsg)
		require.Equal(t, "new", got.Ex)
		require.WithinDuration(t, time.Now(), got.CreateTime, time.Minute)
	}
}

func TestApplyToAddFriend_BeforeWebhook(t *testing.T) {
	req := func() *relation.ApplyToAddFriendReq {
		return &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: "bob", ReqMsg: "hello", Ex: "extra"}
	}
	t.Run("reject", func(t *testing.T) {
		f := newRelFixture(t)
		f.srv.config.WebhooksConfig.BeforeAddFriend = config.BeforeConfig{Enable: true, Timeout: 5}
		f.replies[cbapi.CallbackBeforeAddFriendCommand] = relReject
		_, err := f.srv.ApplyToAddFriend(relAs("alice"), req())
		require.Equal(t, 5001, relCode(t, err))
		require.Empty(t, f.store.requests)
		require.Empty(t, f.notices())
	})
	t.Run("allow", func(t *testing.T) {
		f := newRelFixture(t)
		f.srv.config.WebhooksConfig.BeforeAddFriend = config.BeforeConfig{Enable: true, Timeout: 5}
		_, err := f.srv.ApplyToAddFriend(relAs("alice"), req())
		require.NoError(t, err)
		require.NotNil(t, f.store.request("alice", "bob"))
		hooks := f.hook(cbapi.CallbackBeforeAddFriendCommand)
		require.Len(t, hooks, 1)
		require.Equal(t, map[string]any{"callbackCommand": cbapi.CallbackBeforeAddFriendCommand, "fromUserID": "alice", "toUserID": "bob", "reqMsg": "hello", "ex": "extra"}, hooks[0])
	})
	t.Run("disabled", func(t *testing.T) {
		f := newRelFixture(t)
		f.replies[cbapi.CallbackBeforeAddFriendCommand] = relReject
		_, err := f.srv.ApplyToAddFriend(relAs("alice"), req())
		require.NoError(t, err)
		require.Empty(t, f.hook(cbapi.CallbackBeforeAddFriendCommand))
	})
	t.Run("malformed reply", func(t *testing.T) {
		f := newRelFixture(t)
		f.srv.config.WebhooksConfig.BeforeAddFriend = config.BeforeConfig{Enable: true, Timeout: 5}
		f.replies[cbapi.CallbackBeforeAddFriendCommand] = "not json"
		_, err := f.srv.ApplyToAddFriend(relAs("alice"), req())
		require.Equal(t, servererrs.DataError, relCode(t, err))
		require.Empty(t, f.store.requests)
	})
}

// KNOWN ISSUE, current behavior. The configuration has failedContinue, and the shipped config sets it to true for these webhooks, but
// nothing reads it: an unreachable webhook server blocks the operation. With failedContinue the request must go through.
func TestKnownIssue_FailedContinueIsIgnoredWhenWebhookIsDown(t *testing.T) {
	f := newRelFixture(t)
	f.srv.webhookClient = newRelDeadWebhook()
	f.srv.config.WebhooksConfig.BeforeAddFriend = config.BeforeConfig{Enable: true, Timeout: 1, FailedContinue: true}
	_, err := f.srv.ApplyToAddFriend(relAs("alice"), &relation.ApplyToAddFriendReq{FromUserID: "alice", ToUserID: "bob"})
	require.Equal(t, servererrs.NetworkError, relCode(t, err))
	require.Empty(t, f.store.requests)
}

func TestRespondFriendApply_AgreeMakesBothSidesFriends(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.AfterAddFriendAgree = config.AfterConfig{Enable: true, Timeout: 5}
	f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
	for _, id := range []string{"alice", "bob"} { // fill the caches
		resp, err := f.srv.GetFriendIDs(relAs(id), &relation.GetFriendIDsReq{UserID: id})
		require.NoError(t, err)
		require.Empty(t, resp.FriendIDs)
	}
	_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: constant.FriendResponseAgree, HandleMsg: "ok"})
	require.NoError(t, err)

	for owner, friend := range map[string]string{"alice": "bob", "bob": "alice"} {
		got := f.store.friend(owner, friend)
		require.NotNil(t, got)
		require.EqualValues(t, constant.BecomeFriendByApply, got.AddSource)
		resp, err := f.srv.GetFriendIDs(relAs(owner), &relation.GetFriendIDsReq{UserID: owner})
		require.NoError(t, err)
		require.Equal(t, []string{friend}, resp.FriendIDs, "cached friend list of %s is stale", owner)
	}
	request := f.store.request("alice", "bob")
	require.EqualValues(t, constant.FriendResponseAgree, request.HandleResult)
	require.Equal(t, "bob", request.HandlerUserID)
	require.Equal(t, "ok", request.HandleMsg)
	require.WithinDuration(t, time.Now(), request.HandleTime, time.Minute)

	require.Equal(t, []relNotice{{constant.FriendApplicationApprovedNotification, "bob", "alice"}}, f.notices())
	var tips sdkws.FriendApplicationApprovedTips
	f.tips(0, &tips)
	require.Equal(t, "ok", tips.HandleMsg)
	require.EqualValues(t, constant.FriendResponseAgree, tips.Request.HandleResult)
	require.Len(t, f.hook(cbapi.CallbackAfterAddFriendAgreeCommand), 1)
}

func TestRespondFriendApply_AgreeWithRequestsInBothDirections(t *testing.T) {
	for _, reverse := range []int32{constant.FriendResponseNotHandle, constant.FriendResponseRefuse} {
		f := newRelFixture(t)
		f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
		f.apply("bob", "alice", reverse, 2000)
		_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: constant.FriendResponseAgree})
		require.NoError(t, err)
		want := reverse
		if reverse == constant.FriendResponseNotHandle {
			want = constant.FriendResponseAgree // both wanted it, nothing is left to handle
		}
		require.Equal(t, want, f.store.request("bob", "alice").HandleResult)
		require.Len(t, f.store.friends, 2)
	}
}

func TestRespondFriendApply_AgreeAddsOnlyTheMissingSide(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob")
	f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
	_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: constant.FriendResponseAgree})
	require.NoError(t, err)
	require.Len(t, f.store.friends, 2)
	require.Equal(t, "remark-bob", f.store.friend("alice", "bob").Remark, "the existing side must keep its settings")
	require.NotNil(t, f.store.friend("bob", "alice"))
}

func TestRespondFriendApply_Refuse(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.BeforeAddFriendAgree = config.BeforeConfig{Enable: true, Timeout: 5}
	f.srv.config.WebhooksConfig.AfterAddFriendAgree = config.AfterConfig{Enable: true, Timeout: 5}
	f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
	_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: constant.FriendResponseRefuse, HandleMsg: "no"})
	require.NoError(t, err)
	require.EqualValues(t, constant.FriendResponseRefuse, f.store.request("alice", "bob").HandleResult)
	require.Equal(t, "no", f.store.request("alice", "bob").HandleMsg)
	require.Empty(t, f.store.friends)
	require.Equal(t, []relNotice{{constant.FriendApplicationRejectedNotification, "bob", "alice"}}, f.notices())
	var tips sdkws.FriendApplicationRejectedTips
	f.tips(0, &tips)
	require.Equal(t, "no", tips.HandleMsg)
	require.Empty(t, f.hooks, "the agree webhooks do not apply to a refusal")
}

// KNOWN ISSUE, current behavior. Agreeing records who handled the request, refusing does not. handlerUserID must be bob.
func TestKnownIssue_RefusedRequestHasNoHandler(t *testing.T) {
	f := newRelFixture(t)
	f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
	_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: constant.FriendResponseRefuse})
	require.NoError(t, err)
	require.Empty(t, f.store.request("alice", "bob").HandlerUserID)
}

func TestRespondFriendApply_ApplicantCannotAnswerOwnRequest(t *testing.T) {
	f := newRelFixture(t)
	f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
	_, err := f.srv.RespondFriendApply(relAs("alice"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: constant.FriendResponseAgree})
	require.Equal(t, errs.NoPermissionError, relCode(t, err))
	require.Zero(t, f.store.request("alice", "bob").HandleResult)
	require.Empty(t, f.store.friends)
}

func TestRespondFriendApply_Rejected(t *testing.T) {
	const agree, refuse = constant.FriendResponseAgree, constant.FriendResponseRefuse
	for name, tt := range map[string]struct {
		prepare func(f *relFixture)
		result  int32
		code    int
		err     error
	}{
		"agree, already agreed":        {prepare: func(f *relFixture) { f.store.requests[0].HandleResult = agree }, result: agree, code: errs.ArgsError},
		"agree, already refused":       {prepare: func(f *relFixture) { f.store.requests[0].HandleResult = refuse }, result: agree, code: errs.ArgsError},
		"refuse, already agreed":       {prepare: func(f *relFixture) { f.store.requests[0].HandleResult = agree }, result: refuse, code: servererrs.FriendRequestHandled},
		"refuse, already refused":      {prepare: func(f *relFixture) { f.store.requests[0].HandleResult = refuse }, result: refuse, code: servererrs.FriendRequestHandled},
		"result 0":                     {result: 0, code: errs.ArgsError},
		"result 2":                     {result: 2, code: errs.ArgsError},
		"result -2":                    {result: -2, code: errs.ArgsError},
		"agree, lookup fails":          {prepare: func(f *relFixture) { f.failOn("request.Take") }, result: agree, err: errRelStorage},
		"agree, update fails":          {prepare: func(f *relFixture) { f.failOn("request.Update") }, result: agree, err: errRelStorage},
		"agree, friend state fails":    {prepare: func(f *relFixture) { f.failOn("friend.Find") }, result: agree, err: errRelStorage},
		"agree, friends not stored":    {prepare: func(f *relFixture) { f.failOn("friend.Create") }, result: agree, err: errRelStorage},
		"refuse, lookup fails":         {prepare: func(f *relFixture) { f.failOn("request.Take") }, result: refuse, err: errRelStorage},
		"refuse, update fails":         {prepare: func(f *relFixture) { f.failOn("request.Update") }, result: refuse, err: errRelStorage},
		"agree, webhook rejects":       {prepare: rejectRelAgree, result: agree, code: 5001},
		"agree, cache not invalidated": {prepare: func(f *relFixture) { f.failOn("cache.Del") }, result: agree, err: errRelStorage},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.srv.config.WebhooksConfig.AfterAddFriendAgree = config.AfterConfig{Enable: true, Timeout: 5}
			f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
			if tt.prepare != nil {
				tt.prepare(f)
			}
			_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: tt.result})
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.Equal(t, tt.code, relCode(t, err))
				require.Empty(t, f.store.friends)
			}
			require.Empty(t, f.notices())
			require.Empty(t, f.hook(cbapi.CallbackAfterAddFriendAgreeCommand))
		})
	}
}

func rejectRelAgree(f *relFixture) {
	f.srv.config.WebhooksConfig.BeforeAddFriendAgree = config.BeforeConfig{Enable: true, Timeout: 5}
	f.replies[cbapi.CallbackBeforeAddFriendAgreeCommand] = relReject
}

func TestRespondFriendApply_RequestDoesNotExist(t *testing.T) {
	for _, result := range []int32{constant.FriendResponseAgree, constant.FriendResponseRefuse} {
		f := newRelFixture(t)
		_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: result})
		require.Error(t, err)
		require.Empty(t, f.store.friends)
		require.Empty(t, f.notices())
	}
}

// KNOWN ISSUE, current behavior. Both agree webhooks send the recipient of the request as "blackUserID", a field name copied from the
// blacklist webhook. It must be "toUserID", as in the add friend webhooks.
func TestKnownIssue_AgreeWebhookNamesRecipientBlackUserID(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.BeforeAddFriendAgree = config.BeforeConfig{Enable: true, Timeout: 5}
	f.srv.config.WebhooksConfig.AfterAddFriendAgree = config.AfterConfig{Enable: true, Timeout: 5}
	f.apply("alice", "bob", constant.FriendResponseNotHandle, 1000)
	_, err := f.srv.RespondFriendApply(relAs("bob"), &relation.RespondFriendApplyReq{FromUserID: "alice", ToUserID: "bob", HandleResult: constant.FriendResponseAgree})
	require.NoError(t, err)
	for _, command := range []string{cbapi.CallbackBeforeAddFriendAgreeCommand, cbapi.CallbackAfterAddFriendAgreeCommand} {
		hooks := f.hook(command)
		require.Len(t, hooks, 1)
		require.Equal(t, "alice", hooks[0]["fromUserID"])
		require.Equal(t, "bob", hooks[0]["blackUserID"])
		require.NotContains(t, hooks[0], "toUserID")
	}
}

func TestDeleteFriend_RemovesOnlyOwnersSide(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.AfterDeleteFriend = config.AfterConfig{Enable: true, Timeout: 5}
	f.mutual("alice", "bob")
	_, err := f.srv.GetFriendIDs(relAs("alice"), &relation.GetFriendIDsReq{UserID: "alice"}) // fill the cache
	require.NoError(t, err)
	_, err = f.srv.DeleteFriend(relAs("alice"), &relation.DeleteFriendReq{OwnerUserID: "alice", FriendUserID: "bob"})
	require.NoError(t, err)
	require.Nil(t, f.store.friend("alice", "bob"))
	require.NotNil(t, f.store.friend("bob", "alice"))
	resp, err := f.srv.GetFriendIDs(relAs("alice"), &relation.GetFriendIDsReq{UserID: "alice"})
	require.NoError(t, err)
	require.Empty(t, resp.FriendIDs)
	require.Equal(t, []relNotice{{constant.FriendDeletedNotification, "alice", "bob"}}, f.notices())
	var tips sdkws.FriendDeletedTips
	f.tips(0, &tips)
	require.Equal(t, "alice", tips.FromToUserID.FromUserID)
	hooks := f.hook(cbapi.CallbackAfterDeleteFriendCommand)
	require.Len(t, hooks, 1)
	require.Equal(t, "bob", hooks[0]["friendUserID"])
}

func TestDeleteFriend_StorageFailure(t *testing.T) {
	for _, op := range []string{"friend.Find", "friend.Delete", "cache.Del"} {
		f := newRelFixture(t)
		f.srv.config.WebhooksConfig.AfterDeleteFriend = config.AfterConfig{Enable: true, Timeout: 5}
		f.mutual("alice", "bob")
		f.failOn(op)
		_, err := f.srv.DeleteFriend(relAs("alice"), &relation.DeleteFriendReq{OwnerUserID: "alice", FriendUserID: "bob"})
		require.ErrorIs(t, err, errRelStorage, op)
		require.Empty(t, f.notices(), op)
		require.Empty(t, f.hooks, op)
	}
}

// KNOWN ISSUE, current behavior. FindFriendsWithError is documented to fail when a friend does not exist, but it never does. So a user
// can "delete" someone who is not a friend, and that person receives a notification. The calls must fail and send nothing.
func TestKnownIssue_ChangingSomeoneWhoIsNotAFriendSucceeds(t *testing.T) {
	t.Run("DeleteFriend", func(t *testing.T) {
		f := newRelFixture(t)
		_, err := f.srv.DeleteFriend(relAs("mallory"), &relation.DeleteFriendReq{OwnerUserID: "mallory", FriendUserID: "bob"})
		require.NoError(t, err)
		require.Equal(t, []relNotice{{constant.FriendDeletedNotification, "mallory", "bob"}}, f.notices())
	})
	t.Run("UpdateFriends", func(t *testing.T) {
		f := newRelFixture(t)
		_, err := f.srv.UpdateFriends(relAs("mallory"), &relation.UpdateFriendsReq{OwnerUserID: "mallory", FriendUserIDs: []string{"bob"}, IsPinned: wrapperspb.Bool(true)})
		require.NoError(t, err)
		require.Equal(t, []relNotice{{constant.FriendsInfoUpdateNotification, "mallory", "mallory"}}, f.notices())
		require.EqualValues(t, 1, f.store.version("mallory").Version, "the friend list changed version although nothing changed")
	})
}

func TestSetFriendRemark(t *testing.T) {
	for _, remark := range []string{"boss", ""} { // an empty remark removes it
		f := newRelFixture(t)
		f.srv.config.WebhooksConfig.AfterSetFriendRemark = config.AfterConfig{Enable: true, Timeout: 5}
		f.mutual("alice", "bob")
		_, err := f.srv.SetFriendRemark(relAs("alice"), &relation.SetFriendRemarkReq{OwnerUserID: "alice", FriendUserID: "bob", Remark: remark})
		require.NoError(t, err)
		require.Equal(t, remark, f.store.friend("alice", "bob").Remark)
		require.Equal(t, "remark-alice", f.store.friend("bob", "alice").Remark)
		require.EqualValues(t, 2, f.store.version("alice").Version, "the friend list must get a new version so that clients sync")
		require.Equal(t, []relNotice{{constant.FriendRemarkSetNotification, "alice", "bob"}}, f.notices())
		hooks := f.hook(cbapi.CallbackAfterSetFriendRemarkCommand)
		require.Len(t, hooks, 1)
		require.Equal(t, remark, hooks[0]["remark"])
	}
}

func TestSetFriendRemark_Failures(t *testing.T) {
	for name, prepare := range map[string]func(f *relFixture){
		"not a friend":   func(f *relFixture) {},
		"lookup fails":   func(f *relFixture) { f.mutual("alice", "bob"); f.failOn("friend.Find") },
		"update fails":   func(f *relFixture) { f.mutual("alice", "bob"); f.failOn("friend.Update") },
		"webhook denies": func(f *relFixture) { f.mutual("alice", "bob"); rejectRelRemark(f) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.srv.config.WebhooksConfig.AfterSetFriendRemark = config.AfterConfig{Enable: true, Timeout: 5}
			prepare(f)
			_, err := f.srv.SetFriendRemark(relAs("alice"), &relation.SetFriendRemarkReq{OwnerUserID: "alice", FriendUserID: "bob", Remark: "boss"})
			require.Error(t, err)
			require.Empty(t, f.notices())
			require.Empty(t, f.hook(cbapi.CallbackAfterSetFriendRemarkCommand))
			if friend := f.store.friend("alice", "bob"); friend != nil {
				require.Equal(t, "remark-bob", friend.Remark)
			}
		})
	}
}

func rejectRelRemark(f *relFixture) {
	f.srv.config.WebhooksConfig.BeforeSetFriendRemark = config.BeforeConfig{Enable: true, Timeout: 5}
	f.replies[cbapi.CallbackBeforeSetFriendRemarkCommand] = relReject
}

func TestSetFriendRemark_WebhookCanReplaceRemark(t *testing.T) {
	for reply, want := range map[string]string{`{"remark":"filtered"}`: "filtered", `{"remark":""}`: "boss"} {
		f := newRelFixture(t)
		f.mutual("alice", "bob")
		f.srv.config.WebhooksConfig.BeforeSetFriendRemark = config.BeforeConfig{Enable: true, Timeout: 5}
		f.replies[cbapi.CallbackBeforeSetFriendRemarkCommand] = reply
		_, err := f.srv.SetFriendRemark(relAs("alice"), &relation.SetFriendRemarkReq{OwnerUserID: "alice", FriendUserID: "bob", Remark: "boss"})
		require.NoError(t, err)
		require.Equal(t, want, f.store.friend("alice", "bob").Remark)
	}
}

// KNOWN ISSUE, current behavior. The webhook is called before the permission check, so a user can make the server report a remark change
// in someone else's name. The permission check must come first, as in the other calls.
func TestKnownIssue_RemarkWebhookIsCalledForForbiddenRequest(t *testing.T) {
	f := newRelFixture(t)
	f.mutual("alice", "bob")
	f.srv.config.WebhooksConfig.BeforeSetFriendRemark = config.BeforeConfig{Enable: true, Timeout: 5}
	_, err := f.srv.SetFriendRemark(relAs("mallory"), &relation.SetFriendRemarkReq{OwnerUserID: "alice", FriendUserID: "bob", Remark: "forged"})
	require.Equal(t, errs.NoPermissionError, relCode(t, err))
	hooks := f.hook(cbapi.CallbackBeforeSetFriendRemarkCommand)
	require.Len(t, hooks, 1)
	require.Equal(t, "alice", hooks[0]["ownerUserID"])
	require.Equal(t, "forged", hooks[0]["remark"])
}

// KNOWN ISSUE, current behavior. The remark notification looks up the new version of the friend's list instead of the owner's, which is
// the one that changed. friendVersion and friendVersionID must describe alice's friend list, version 2.
func TestKnownIssue_RemarkNotificationHasNoVersion(t *testing.T) {
	f := newRelFixture(t)
	f.mutual("alice", "bob")
	_, err := f.srv.SetFriendRemark(relAs("alice"), &relation.SetFriendRemarkReq{OwnerUserID: "alice", FriendUserID: "bob", Remark: "boss"})
	require.NoError(t, err)
	require.EqualValues(t, 2, f.store.version("alice").Version)
	var tips sdkws.FriendInfoChangedTips
	f.tips(0, &tips)
	require.Equal(t, "alice", tips.FromToUserID.FromUserID)
	require.Equal(t, "bob", tips.FromToUserID.ToUserID)
	require.Zero(t, tips.FriendVersion)
	require.Empty(t, tips.FriendVersionID)
}

func TestUpdateFriends_ChangesOnlyGivenFields(t *testing.T) {
	for name, tt := range map[string]struct {
		req    *relation.UpdateFriendsReq
		pinned bool
		remark string
		ex     string
	}{
		"pin":            {&relation.UpdateFriendsReq{IsPinned: wrapperspb.Bool(true)}, true, "remark-bob", "ex"},
		"unpin":          {&relation.UpdateFriendsReq{IsPinned: wrapperspb.Bool(false)}, false, "remark-bob", "ex"},
		"remark":         {&relation.UpdateFriendsReq{Remark: wrapperspb.String("boss")}, false, "boss", "ex"},
		"clear remark":   {&relation.UpdateFriendsReq{Remark: wrapperspb.String("")}, false, "", "ex"},
		"ex":             {&relation.UpdateFriendsReq{Ex: wrapperspb.String("new")}, false, "remark-bob", "new"},
		"all three":      {&relation.UpdateFriendsReq{IsPinned: wrapperspb.Bool(true), Remark: wrapperspb.String("boss"), Ex: wrapperspb.String("new")}, true, "boss", "new"},
		"nothing at all": {&relation.UpdateFriendsReq{}, false, "remark-bob", "ex"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.befriend("alice", "bob", "carol")
			tt.req.OwnerUserID, tt.req.FriendUserIDs = "alice", []string{"bob"}
			_, err := f.srv.UpdateFriends(relAs("alice"), tt.req)
			require.NoError(t, err)
			got := f.store.friend("alice", "bob")
			require.Equal(t, tt.pinned, got.IsPinned)
			require.Equal(t, tt.remark, got.Remark)
			require.Equal(t, tt.ex, got.Ex)
			require.Equal(t, "remark-carol", f.store.friend("alice", "carol").Remark)
			require.Equal(t, []relNotice{{constant.FriendsInfoUpdateNotification, "alice", "alice"}}, f.notices())
			var tips sdkws.FriendsInfoUpdateTips
			f.tips(0, &tips)
			require.Equal(t, []string{"bob"}, tips.FriendIDs)
			require.Equal(t, "alice", tips.FromToUserID.ToUserID)
		})
	}
}

func TestUpdateFriends_Several(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob", "carol", "dave")
	_, err := f.srv.UpdateFriends(relAs("alice"), &relation.UpdateFriendsReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob", "carol"}, IsPinned: wrapperspb.Bool(true)})
	require.NoError(t, err)
	require.True(t, f.store.friend("alice", "bob").IsPinned)
	require.True(t, f.store.friend("alice", "carol").IsPinned)
	require.False(t, f.store.friend("alice", "dave").IsPinned)
}

func TestUpdateFriends_Rejected(t *testing.T) {
	for name, tt := range map[string]struct {
		ids  []string
		fail string
	}{
		"empty list":    {ids: nil},
		"repeated IDs":  {ids: []string{"bob", "bob"}},
		"lookup fails":  {ids: []string{"bob"}, fail: "friend.Find"},
		"storage fails": {ids: []string{"bob"}, fail: "friend.Update"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.befriend("alice", "bob")
			if tt.fail != "" {
				f.failOn(tt.fail)
			}
			_, err := f.srv.UpdateFriends(relAs("alice"), &relation.UpdateFriendsReq{OwnerUserID: "alice", FriendUserIDs: tt.ids, IsPinned: wrapperspb.Bool(true)})
			if tt.fail != "" {
				require.ErrorIs(t, err, errRelStorage)
			} else {
				require.Equal(t, errs.ArgsError, relCode(t, err))
			}
			require.False(t, f.store.friend("alice", "bob").IsPinned)
			require.Empty(t, f.notices())
		})
	}
}

func TestImportFriends_MakesFriendsInBothDirections(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.AfterImportFriends = config.AfterConfig{Enable: true, Timeout: 5}
	f.befriend("alice", "bob") // half of the friendship exists already
	_, err := f.srv.ImportFriends(relAs("imAdmin"), &relation.ImportFriendReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob", "carol"}})
	require.NoError(t, err)
	require.Len(t, f.store.friends, 4)
	require.Equal(t, "remark-bob", f.store.friend("alice", "bob").Remark, "an existing friend must keep its settings")
	for _, pair := range [][2]string{{"bob", "alice"}, {"alice", "carol"}, {"carol", "alice"}} {
		got := f.store.friend(pair[0], pair[1])
		require.NotNil(t, got, pair)
		require.EqualValues(t, constant.BecomeFriendByImport, got.AddSource)
		require.Equal(t, "imAdmin", got.OperatorUserID)
	}
	require.Nil(t, f.store.friend("bob", "carol"))
	require.Equal(t, []relNotice{
		{constant.FriendApplicationApprovedNotification, "bob", "alice"},
		{constant.FriendApplicationApprovedNotification, "carol", "alice"},
	}, f.notices())
	var tips sdkws.FriendApplicationApprovedTips
	f.tips(0, &tips)
	require.Nil(t, tips.Request, "there is no friend request behind an import")
	require.Len(t, f.hook(cbapi.CallbackAfterImportFriendsCommand), 1)
}

func TestImportFriends_Rejected(t *testing.T) {
	for name, tt := range map[string]struct {
		user    string
		friends []string
		prepare func(f *relFixture)
		code    int
		err     error
	}{
		"ordinary user imports for self": {user: "alice", friends: []string{"bob"}, code: errs.NoPermissionError},
		"unknown friend":                 {user: "imAdmin", friends: []string{"bob", "ghost"}, code: errs.RecordNotFoundError},
		"user service down":              {user: "imAdmin", friends: []string{"bob"}, prepare: func(f *relFixture) { f.users.err = errRelStorage }, err: errRelStorage},
		"storage fails":                  {user: "imAdmin", friends: []string{"bob"}, prepare: func(f *relFixture) { f.failOn("friend.Create") }, err: errRelStorage},
		"webhook rejects": {user: "imAdmin", friends: []string{"bob"}, prepare: func(f *relFixture) {
			f.srv.config.WebhooksConfig.BeforeImportFriends = config.BeforeConfig{Enable: true, Timeout: 5}
			f.replies[cbapi.CallbackBeforeImportFriendsCommand] = relReject
		}, code: 5001},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.srv.config.WebhooksConfig.AfterImportFriends = config.AfterConfig{Enable: true, Timeout: 5}
			if tt.prepare != nil {
				tt.prepare(f)
			}
			_, err := f.srv.ImportFriends(relAs(tt.user), &relation.ImportFriendReq{OwnerUserID: "alice", FriendUserIDs: tt.friends})
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.Equal(t, tt.code, relCode(t, err))
			}
			require.Empty(t, f.store.friends)
			require.Empty(t, f.notices())
			require.Empty(t, f.hook(cbapi.CallbackAfterImportFriendsCommand))
		})
	}
}

// KNOWN ISSUE, current behavior. The user check counts distinct users and runs first, so a repeated ID or the owner's own ID is reported as
// "user not found" (1004). The checks written for these cases are never reached; they must answer 1001 and 1301.
func TestKnownIssue_ImportReportsRepeatedOrOwnIDAsUnknownUser(t *testing.T) {
	for name, friends := range map[string][]string{"repeated": {"bob", "bob"}, "self": {"alice"}} {
		f := newRelFixture(t)
		_, err := f.srv.ImportFriends(relAs("imAdmin"), &relation.ImportFriendReq{OwnerUserID: "alice", FriendUserIDs: friends})
		require.Equal(t, errs.RecordNotFoundError, relCode(t, err), name)
		require.Empty(t, f.store.friends, name)
	}
}

func TestImportFriends_WebhookCanReplaceList(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.BeforeImportFriends = config.BeforeConfig{Enable: true, Timeout: 5}
	f.replies[cbapi.CallbackBeforeImportFriendsCommand] = `{"friendUserIDs":["carol"]}`
	_, err := f.srv.ImportFriends(relAs("imAdmin"), &relation.ImportFriendReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob"}})
	require.NoError(t, err)
	require.Nil(t, f.store.friend("alice", "bob"))
	require.NotNil(t, f.store.friend("alice", "carol"))
	require.Equal(t, []relNotice{{constant.FriendApplicationApprovedNotification, "carol", "alice"}}, f.notices())
}

// KNOWN ISSUE, current behavior. The list returned by the import webhook is stored without checking that the users exist, and reading a
// friend list that contains an unknown user panics. One wrong ID makes the whole friend list unreadable. Unknown users must be rejected
// on import and skipped when reading.
func TestKnownIssue_UnknownUserFromImportWebhookBreaksFriendList(t *testing.T) {
	f := newRelFixture(t)
	f.srv.config.WebhooksConfig.BeforeImportFriends = config.BeforeConfig{Enable: true, Timeout: 5}
	f.replies[cbapi.CallbackBeforeImportFriendsCommand] = `{"friendUserIDs":["bob","ghost"]}`
	_, err := f.srv.ImportFriends(relAs("imAdmin"), &relation.ImportFriendReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob"}})
	require.NoError(t, err)
	require.NotNil(t, f.store.friend("alice", "ghost"))
	require.Panics(t, func() {
		_, _ = f.srv.GetPaginationFriends(relAs("alice"), &relation.GetPaginationFriendsReq{UserID: "alice", Pagination: relPaging(1, 10)})
	})
}

func TestGetPaginationFriends(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob", "carol", "dave")
	_, err := f.srv.UpdateFriends(relAs("alice"), &relation.UpdateFriendsReq{OwnerUserID: "alice", FriendUserIDs: []string{"dave"}, IsPinned: wrapperspb.Bool(true)})
	require.NoError(t, err)
	for page, want := range map[int32][]string{1: {"dave", "bob"}, 2: {"carol"}, 3: nil} {
		resp, err := f.srv.GetPaginationFriends(relAs("alice"), &relation.GetPaginationFriendsReq{UserID: "alice", Pagination: relPaging(page, 2)})
		require.NoError(t, err)
		require.EqualValues(t, 3, resp.Total)
		var got []string
		for _, info := range resp.FriendsInfo {
			got = append(got, info.FriendUser.UserID)
			require.Equal(t, "alice", info.OwnerUserID)
			require.Equal(t, "nick-"+info.FriendUser.UserID, info.FriendUser.Nickname)
			require.Equal(t, "face-"+info.FriendUser.UserID, info.FriendUser.FaceURL)
			require.Equal(t, "remark-"+info.FriendUser.UserID, info.Remark)
			require.Equal(t, info.FriendUser.UserID == "dave", info.IsPinned)
		}
		require.Equal(t, want, got, "page %d", page)
	}
	resp, err := f.srv.GetPaginationFriends(relAs("bob"), &relation.GetPaginationFriendsReq{UserID: "bob", Pagination: relPaging(1, 2)})
	require.NoError(t, err)
	require.Zero(t, resp.Total)
	require.Empty(t, resp.FriendsInfo)
}

func TestGetDesignatedFriends(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob")
	get := func(ids ...string) (*relation.GetDesignatedFriendsResp, error) {
		return f.srv.GetDesignatedFriends(relAs("alice"), &relation.GetDesignatedFriendsReq{OwnerUserID: "alice", FriendUserIDs: ids})
	}
	resp, err := get("bob", "carol") // users who are not friends are left out
	require.NoError(t, err)
	require.Len(t, resp.FriendsInfo, 1)
	require.Equal(t, "bob", resp.FriendsInfo[0].FriendUser.UserID)
	require.Equal(t, "nick-bob", resp.FriendsInfo[0].FriendUser.Nickname)
	resp, err = get()
	require.NoError(t, err)
	require.Empty(t, resp.FriendsInfo)
	_, err = get("bob", "bob")
	require.Equal(t, errs.ArgsError, relCode(t, err))
	f.users.err = errRelStorage
	_, err = get("bob")
	require.ErrorIs(t, err, errRelStorage)
}

func TestGetFriendInfo_ReturnsStoredFields(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob")
	resp, err := f.srv.GetFriendInfo(relAs("alice"), &relation.GetFriendInfoReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob", "carol"}})
	require.NoError(t, err)
	require.Len(t, resp.FriendInfos, 1)
	got := resp.FriendInfos[0]
	require.Equal(t, "alice", got.OwnerUserID)
	require.Equal(t, "bob", got.FriendUserID)
	require.Equal(t, "remark-bob", got.Remark)
	require.EqualValues(t, 1700000000123, got.CreateTime)
	require.EqualValues(t, 2, got.AddSource)
	require.Equal(t, "ex", got.Ex)
}

func TestGetSpecifiedFriendsInfo(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob", "carol")
	f.block("alice", "carol", "dave")
	get := func(ids ...string) (*relation.GetSpecifiedFriendsInfoResp, error) {
		return f.srv.GetSpecifiedFriendsInfo(relAs("alice"), &relation.GetSpecifiedFriendsInfoReq{OwnerUserID: "alice", UserIDList: ids})
	}
	resp, err := get("mallory", "dave", "carol", "bob", "ghost")
	require.NoError(t, err)
	type row struct {
		id            string
		friend, black bool
	}
	var got []row
	for _, info := range resp.Infos {
		got = append(got, row{info.UserInfo.UserID, info.FriendInfo != nil, info.BlackInfo != nil})
	}
	require.Equal(t, []row{{"mallory", false, false}, {"dave", false, true}, {"carol", true, true}, {"bob", true, false}}, got, "unknown users are left out, the order is kept")
	require.Equal(t, "remark-bob", resp.Infos[3].FriendInfo.Remark)
	require.Equal(t, "why", resp.Infos[1].BlackInfo.Ex)

	_, err = get()
	require.Equal(t, errs.ArgsError, relCode(t, err))
	_, err = get("bob", "bob")
	require.Equal(t, errs.ArgsError, relCode(t, err))
	f.failOn("black.Find")
	_, err = get("bob")
	require.ErrorIs(t, err, errRelStorage)
}

// KNOWN ISSUE, current behavior. createTime of the same friend or blocked user is in seconds in the list and in milliseconds when users are
// named. All answers must use milliseconds, like the times of users and friend requests.
func TestKnownIssue_CreateTimeUnitDependsOnTheCall(t *testing.T) {
	f := newRelFixture(t)
	f.befriend("alice", "bob")
	f.block("alice", "bob")
	friends, err := f.srv.GetDesignatedFriends(relAs("alice"), &relation.GetDesignatedFriendsReq{OwnerUserID: "alice", FriendUserIDs: []string{"bob"}})
	require.NoError(t, err)
	specified, err := f.srv.GetSpecifiedFriendsInfo(relAs("alice"), &relation.GetSpecifiedFriendsInfoReq{OwnerUserID: "alice", UserIDList: []string{"bob"}})
	require.NoError(t, err)
	require.EqualValues(t, 1700000000, friends.FriendsInfo[0].CreateTime)
	require.EqualValues(t, 1700000000123, specified.Infos[0].FriendInfo.CreateTime)

	blacks, err := f.srv.GetPaginationBlacks(relAs("alice"), &relation.GetPaginationBlacksReq{UserID: "alice", Pagination: relPaging(1, 10)})
	require.NoError(t, err)
	named, err := f.srv.GetSpecifiedBlacks(relAs("alice"), &relation.GetSpecifiedBlacksReq{OwnerUserID: "alice", UserIDList: []string{"bob"}})
	require.NoError(t, err)
	require.EqualValues(t, 1700000000, blacks.Blacks[0].CreateTime)
	require.EqualValues(t, 1700000000123, named.Blacks[0].CreateTime)
}

func TestIsFriend_TellsTheTwoDirectionsApart(t *testing.T) {
	for name, tt := range map[string]struct {
		prepare  func(f *relFixture)
		in1, in2 bool
	}{
		"strangers":            {func(f *relFixture) {}, false, false},
		"bob is in alice's":    {func(f *relFixture) { f.befriend("alice", "bob") }, true, false},
		"alice is in bob's":    {func(f *relFixture) { f.befriend("bob", "alice") }, false, true},
		"friends of eachother": {func(f *relFixture) { f.mutual("alice", "bob") }, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			tt.prepare(f)
			resp, err := f.srv.IsFriend(relAs("alice"), &relation.IsFriendReq{UserID1: "alice", UserID2: "bob"})
			require.NoError(t, err)
			require.Equal(t, tt.in1, resp.InUser1Friends)
			require.Equal(t, tt.in2, resp.InUser2Friends)
		})
	}
}

func TestFriendApplyLists(t *testing.T) {
	const wait, agree, refuse = constant.FriendResponseNotHandle, constant.FriendResponseAgree, constant.FriendResponseRefuse
	f := newRelFixture(t)
	f.apply("bob", "alice", wait, 1000)
	f.apply("carol", "alice", agree, 2000)
	f.apply("dave", "alice", refuse, 3000)
	f.apply("alice", "mallory", wait, 4000)
	f.apply("alice", "bob", refuse, 5000)

	for name, tt := range map[string]struct {
		results []int32
		page    int32
		total   int32
		want    []string
	}{
		"everything, newest first": {nil, 1, 3, []string{"dave", "carol"}},
		"last page":                {nil, 2, 3, []string{"bob"}},
		"past the end":             {nil, 3, 3, nil},
		"not handled":              {[]int32{wait}, 1, 1, []string{"bob"}},
		"handled":                  {[]int32{agree, refuse}, 1, 2, []string{"dave", "carol"}},
		"unknown result":           {[]int32{9}, 1, 0, nil},
	} {
		t.Run("to me/"+name, func(t *testing.T) {
			resp, err := f.srv.GetPaginationFriendsApplyTo(relAs("alice"), &relation.GetPaginationFriendsApplyToReq{UserID: "alice", HandleResults: tt.results, Pagination: relPaging(tt.page, 2)})
			require.NoError(t, err)
			require.Equal(t, tt.total, resp.Total)
			var got []string
			for _, r := range resp.FriendRequests {
				got = append(got, r.FromUserID)
				require.Equal(t, "alice", r.ToUserID)
				require.Equal(t, "nick-"+r.FromUserID, r.FromNickname)
				require.Equal(t, "nick-alice", r.ToNickname)
				require.Equal(t, "hi from "+r.FromUserID, r.ReqMsg)
			}
			require.Equal(t, tt.want, got)
		})
	}
	t.Run("from me", func(t *testing.T) {
		resp, err := f.srv.GetPaginationFriendsApplyFrom(relAs("alice"), &relation.GetPaginationFriendsApplyFromReq{UserID: "alice", Pagination: relPaging(1, 10)})
		require.NoError(t, err)
		require.EqualValues(t, 2, resp.Total)
		require.Equal(t, "bob", resp.FriendRequests[0].ToUserID)
		require.EqualValues(t, 5000, resp.FriendRequests[0].CreateTime)
		require.Equal(t, "mallory", resp.FriendRequests[1].ToUserID)
		resp, err = f.srv.GetPaginationFriendsApplyFrom(relAs("alice"), &relation.GetPaginationFriendsApplyFromReq{UserID: "alice", HandleResults: []int32{wait}, Pagination: relPaging(1, 10)})
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.Total)
		require.Equal(t, "mallory", resp.FriendRequests[0].ToUserID)
	})
	t.Run("between two users", func(t *testing.T) {
		resp, err := f.srv.GetDesignatedFriendsApply(relAs("bob"), &relation.GetDesignatedFriendsApplyReq{FromUserID: "alice", ToUserID: "bob"})
		require.NoError(t, err)
		require.Len(t, resp.FriendRequests, 2, "both directions")
		resp, err = f.srv.GetDesignatedFriendsApply(relAs("bob"), &relation.GetDesignatedFriendsApplyReq{FromUserID: "bob", ToUserID: "carol"})
		require.NoError(t, err)
		require.Empty(t, resp.FriendRequests)
	})
	t.Run("unhandled count", func(t *testing.T) {
		f.apply("mallory", "alice", wait, 6000)
		for since, want := range map[int64]int64{0: 2, 1000: 1, 5999: 1, 6000: 0} {
			resp, err := f.srv.GetSelfUnhandledApplyCount(relAs("alice"), &relation.GetSelfUnhandledApplyCountReq{UserID: "alice", Time: since})
			require.NoError(t, err)
			require.Equal(t, want, resp.Count, "since %d", since)
		}
	})
}

func TestFriendQueries_ReportStorageFailure(t *testing.T) {
	fail := map[string][]string{
		"GetFriendInfo": {"friend.Find"}, "GetDesignatedFriends": {"friend.Find"}, "GetPaginationFriends": {"friend.Find"},
		"GetFriendIDs": {"cache.GetFriendIDs:alice"}, "GetSpecifiedFriendsInfo": {"friend.Find", "black.Find"},
		"GetPaginationFriendsApplyTo": {"request.Find"}, "GetPaginationFriendsApplyFrom": {"request.Find"},
		"GetSelfUnhandledApplyCount": {"request.Find"}, "GetDesignatedFriendsApply": {"request.FindBoth"},
		"IsFriend": {"cache.GetFriendIDs:alice", "cache.GetFriendIDs:bob"}, "IsBlack": {"black.Find"},
		"GetPaginationBlacks": {"black.Find"}, "GetSpecifiedBlacks": {"black.Find"},
		"GetFullFriendUserIDs": {"cache.GetFriendIDs:alice", "cache.FindMaxFriendVersion"}, "GetIncrementalFriends": {"cache.FindMaxFriendVersion"},
	}
	for _, tt := range relOwnerCalls {
		for _, op := range fail[tt.name] {
			f := newRelAccessFixture(t)
			f.failOn(op)
			require.ErrorIs(t, tt.call(f.srv, relAs("alice")), errRelStorage, "%s, %s", tt.name, op)
		}
	}
	for _, name := range []string{"GetDesignatedFriends", "GetPaginationFriends", "GetSpecifiedFriendsInfo", "GetPaginationFriendsApplyTo", "GetPaginationFriendsApplyFrom", "GetDesignatedFriendsApply", "GetPaginationBlacks", "GetSpecifiedBlacks"} {
		i := slices.IndexFunc(relOwnerCalls, func(c struct {
			name       string
			otherParty bool
			call       func(s *friendServer, ctx context.Context) error
		}) bool {
			return c.name == name
		})
		f := newRelAccessFixture(t)
		f.users.err = errRelStorage
		require.ErrorIs(t, relOwnerCalls[i].call(f.srv, relAs("alice")), errRelStorage, name)
	}
}
