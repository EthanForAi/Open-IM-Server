package group

import (
	"strconv"
	"testing"

	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/stretchr/testify/require"
)

// The API and the rpc server call Check before a request reaches the methods of this package, which rely on it for
// empty ids, the page number and the number of ids.
func TestGroupRequestCheck(t *testing.T) {
	ids := func(n int) []string {
		list := make([]string, n)
		for i := range list {
			list[i] = strconv.Itoa(i)
		}
		return list
	}
	members := func(n int) []*pbgroup.SetGroupMemberInfo { return make([]*pbgroup.SetGroupMemberInfo, n) }
	info := &sdkws.GroupInfo{GroupType: 2}
	type checker interface{ Check() error }
	for name, requests := range map[string]struct{ valid, invalid []checker }{
		"create": {
			[]checker{&pbgroup.CreateGroupReq{OwnerUserID: "u", GroupInfo: info}, &pbgroup.CreateGroupReq{OwnerUserID: "u", GroupInfo: info, MemberUserIDs: ids(1000)}},
			[]checker{
				&pbgroup.CreateGroupReq{OwnerUserID: "u"}, &pbgroup.CreateGroupReq{GroupInfo: info},
				&pbgroup.CreateGroupReq{OwnerUserID: "u", GroupInfo: &sdkws.GroupInfo{GroupType: 3}}, &pbgroup.CreateGroupReq{OwnerUserID: "u", GroupInfo: &sdkws.GroupInfo{GroupType: -1}},
				&pbgroup.CreateGroupReq{OwnerUserID: "u", GroupInfo: info, MemberUserIDs: ids(1001)},
			},
		},
		"invite": {
			[]checker{&pbgroup.InviteUserToGroupReq{GroupID: "g", InvitedUserIDs: ids(1000)}},
			[]checker{&pbgroup.InviteUserToGroupReq{InvitedUserIDs: ids(1)}, &pbgroup.InviteUserToGroupReq{GroupID: "g"}, &pbgroup.InviteUserToGroupReq{GroupID: "g", InvitedUserIDs: ids(1001)}},
		},
		"join": {
			[]checker{&pbgroup.JoinGroupReq{GroupID: "g", JoinSource: 1}, &pbgroup.JoinGroupReq{GroupID: "g", JoinSource: 4}, &pbgroup.JoinGroupReq{GroupID: "g", JoinSource: 2, InviterUserID: "u"}},
			[]checker{&pbgroup.JoinGroupReq{JoinSource: 3}, &pbgroup.JoinGroupReq{GroupID: "g"}, &pbgroup.JoinGroupReq{GroupID: "g", JoinSource: 5}, &pbgroup.JoinGroupReq{GroupID: "g", JoinSource: 2}},
		},
		"answer application": {
			[]checker{&pbgroup.GroupApplicationResponseReq{GroupID: "g", FromUserID: "u", HandleResult: 1}, &pbgroup.GroupApplicationResponseReq{GroupID: "g", FromUserID: "u", HandleResult: -1}},
			[]checker{&pbgroup.GroupApplicationResponseReq{FromUserID: "u"}, &pbgroup.GroupApplicationResponseReq{GroupID: "g"}, &pbgroup.GroupApplicationResponseReq{GroupID: "g", FromUserID: "u", HandleResult: 2}, &pbgroup.GroupApplicationResponseReq{GroupID: "g", FromUserID: "u", HandleResult: -2}},
		},
		"kick": {
			[]checker{&pbgroup.KickGroupMemberReq{GroupID: "g", KickedUserIDs: ids(1000)}},
			[]checker{&pbgroup.KickGroupMemberReq{KickedUserIDs: ids(1)}, &pbgroup.KickGroupMemberReq{GroupID: "g"}, &pbgroup.KickGroupMemberReq{GroupID: "g", KickedUserIDs: ids(1001)}},
		},
		"quit":    {[]checker{&pbgroup.QuitGroupReq{GroupID: "g"}}, []checker{&pbgroup.QuitGroupReq{}}},
		"dismiss": {[]checker{&pbgroup.DismissGroupReq{GroupID: "g"}}, []checker{&pbgroup.DismissGroupReq{}}},
		"transfer": {
			[]checker{&pbgroup.TransferGroupOwnerReq{GroupID: "g", OldOwnerUserID: "a", NewOwnerUserID: "b"}},
			[]checker{&pbgroup.TransferGroupOwnerReq{OldOwnerUserID: "a", NewOwnerUserID: "b"}, &pbgroup.TransferGroupOwnerReq{GroupID: "g", NewOwnerUserID: "b"}, &pbgroup.TransferGroupOwnerReq{GroupID: "g", OldOwnerUserID: "a"}},
		},
		"mute": {
			[]checker{&pbgroup.MuteGroupMemberReq{GroupID: "g", UserID: "u", MutedSeconds: 1}, &pbgroup.CancelMuteGroupMemberReq{GroupID: "g", UserID: "u"}, &pbgroup.MuteGroupReq{GroupID: "g"}, &pbgroup.CancelMuteGroupReq{GroupID: "g"}},
			[]checker{&pbgroup.MuteGroupMemberReq{GroupID: "g", UserID: "u"}, &pbgroup.MuteGroupMemberReq{UserID: "u", MutedSeconds: 1}, &pbgroup.MuteGroupMemberReq{GroupID: "g", MutedSeconds: 1},
				&pbgroup.CancelMuteGroupMemberReq{UserID: "u"}, &pbgroup.CancelMuteGroupMemberReq{GroupID: "g"}, &pbgroup.MuteGroupReq{}, &pbgroup.CancelMuteGroupReq{}},
		},
		"set info": {
			[]checker{&pbgroup.SetGroupInfoReq{GroupInfoForSet: &sdkws.GroupInfoForSet{GroupID: "g"}}},
			[]checker{&pbgroup.SetGroupInfoReq{}, &pbgroup.SetGroupInfoReq{GroupInfoForSet: &sdkws.GroupInfoForSet{}}},
		},
		"set member": {
			[]checker{&pbgroup.SetGroupMemberInfoReq{Members: members(1000)}, &pbgroup.SetGroupMemberInfo{GroupID: "g", UserID: "u"}},
			[]checker{&pbgroup.SetGroupMemberInfoReq{}, &pbgroup.SetGroupMemberInfoReq{Members: members(1001)}, &pbgroup.SetGroupMemberInfo{UserID: "u"}, &pbgroup.SetGroupMemberInfo{GroupID: "g"}},
		},
		"lists": {
			[]checker{&pbgroup.GetGroupMemberListReq{GroupID: "g", Pagination: envPage(1, 10), Filter: 5}, &pbgroup.GetJoinedGroupListReq{FromUserID: "u", Pagination: envPage(1, 10)}, &pbgroup.GetGroupsReq{Pagination: envPage(1, 10)}},
			[]checker{
				&pbgroup.GetGroupMemberListReq{GroupID: "g"}, &pbgroup.GetGroupMemberListReq{GroupID: "g", Pagination: envPage(0, 10)}, &pbgroup.GetGroupMemberListReq{GroupID: "g", Pagination: envPage(1, 10), Filter: 6},
				&pbgroup.GetGroupMemberListReq{GroupID: "g", Pagination: envPage(1, 10), Filter: -1}, &pbgroup.GetGroupMembersCMSReq{GroupID: "g", Pagination: envPage(0, 10)}, &pbgroup.GetGroupsReq{Pagination: envPage(-1, 10)},
				&pbgroup.GetJoinedGroupListReq{FromUserID: "u", Pagination: envPage(0, 10)}, &pbgroup.GetJoinedGroupListReq{Pagination: envPage(1, 10)},
				&pbgroup.GetGroupApplicationListReq{Pagination: envPage(1, 10)}, &pbgroup.GetGroupApplicationListReq{FromUserID: "u"}, &pbgroup.GetUserReqApplicationListReq{Pagination: envPage(1, 10)}, &pbgroup.GetUserReqApplicationListReq{UserID: "u"},
			},
		},
		"queries by id": {
			[]checker{&pbgroup.GetGroupAbstractInfoReq{GroupIDs: ids(1000)}, &pbgroup.GetUserInGroupMembersReq{UserID: "u", GroupIDs: ids(1000)}, &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: "g", UserIDs: ids(1000)}},
			[]checker{
				&pbgroup.GetGroupAbstractInfoReq{GroupIDs: ids(1001)}, &pbgroup.GetUserInGroupMembersReq{UserID: "u", GroupIDs: ids(1001)}, &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: "g", UserIDs: ids(1001)},
				&pbgroup.GetGroupsInfoReq{}, &pbgroup.GetGroupMembersInfoReq{GroupID: "g"}, &pbgroup.GetGroupMemberUserIDsReq{}, &pbgroup.GetGroupMemberRoleLevelReq{GroupID: "g"},
				&pbgroup.GetGroupInfoCacheReq{}, &pbgroup.GetGroupMemberCacheReq{GroupID: "g"}, &pbgroup.GetFullGroupMemberUserIDsReq{}, &pbgroup.GetFullJoinGroupIDsReq{},
			},
		},
		"statistics": {[]checker{&pbgroup.GroupCreateCountReq{Start: 1, End: 1}}, []checker{&pbgroup.GroupCreateCountReq{End: 1}, &pbgroup.GroupCreateCountReq{Start: 1}, &pbgroup.GroupCreateCountReq{Start: -1, End: 1}}},
	} {
		t.Run(name, func(t *testing.T) {
			for i, req := range requests.valid {
				require.NoError(t, req.Check(), "valid request %d", i)
			}
			for i, req := range requests.invalid {
				require.Error(t, req.Check(), "invalid request %d", i)
			}
		})
	}
}
