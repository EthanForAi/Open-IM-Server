package group

import (
	"testing"
	"time"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/utils/datautil"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

func envMemberIDs(members []*sdkws.GroupMemberFullInfo) []string {
	return datautil.Slice(members, (*sdkws.GroupMemberFullInfo).GetUserID)
}

func envGroupIDs(groups []*sdkws.GroupInfo) []string {
	return datautil.Slice(groups, (*sdkws.GroupInfo).GetGroupID)
}

// Who may read what. 0 means allowed.
func TestGroupReadPermissionMatrix(t *testing.T) {
	const denied = codeNoPermission
	operators := []string{"owner", "admin1", "member1", "stranger1", envAdmin}
	for _, tt := range []struct {
		name  string
		codes [5]int
		call  func(e *groupEnv, op string) error
	}{
		{"all members", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupAllMember(asUser(op), &pbgroup.GetGroupAllMemberReq{GroupID: envGroup})
			return err
		}},
		{"member list", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupMemberList(asUser(op), &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Pagination: envPage(1, 10)})
			return err
		}},
		{"members info", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupMembersInfo(asUser(op), &pbgroup.GetGroupMembersInfoReq{GroupID: envGroup, UserIDs: []string{"member2"}})
			return err
		}},
		{"members cms", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupMembersCMS(asUser(op), &pbgroup.GetGroupMembersCMSReq{GroupID: envGroup, Pagination: envPage(1, 10)})
			return err
		}},
		{"members by role", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupMemberRoleLevel(asUser(op), &pbgroup.GetGroupMemberRoleLevelReq{GroupID: envGroup, RoleLevels: []int32{constant.GroupAdmin}})
			return err
		}},
		{"member ids", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupMemberUserIDs(asUser(op), &pbgroup.GetGroupMemberUserIDsReq{GroupID: envGroup})
			return err
		}},
		{"full member ids", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetFullGroupMemberUserIDs(asUser(op), &pbgroup.GetFullGroupMemberUserIDsReq{GroupID: envGroup})
			return err
		}},
		{"incremental members", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetIncrementalGroupMember(asUser(op), &pbgroup.GetIncrementalGroupMemberReq{GroupID: envGroup})
			return err
		}},
		{"abstract", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupAbstractInfo(asUser(op), &pbgroup.GetGroupAbstractInfoReq{GroupIDs: []string{envGroup}})
			return err
		}},
		{"member cache", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupMemberCache(asUser(op), &pbgroup.GetGroupMemberCacheReq{GroupID: envGroup, GroupMemberID: "member2"})
			return err
		}},
		// Users look up a group before they join it.
		{"groups info", [5]int{0, 0, 0, 0, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupsInfo(asUser(op), &pbgroup.GetGroupsInfoReq{GroupIDs: []string{envGroup}})
			return err
		}},
		{"applications of a group", [5]int{0, 0, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupApplicationList(asUser(op), &pbgroup.GetGroupApplicationListReq{FromUserID: op, GroupIDs: []string{envGroup}, Pagination: envPage(1, 10)})
			return err
		}},
		{"applications of users", [5]int{0, 0, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupUsersReqApplicationList(asUser(op), &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: envGroup, UserIDs: []string{"stranger2"}})
			return err
		}},
		{"application of one user", [5]int{0, 0, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetSpecifiedUserGroupRequestInfo(asUser(op), &pbgroup.GetSpecifiedUserGroupRequestInfoReq{GroupID: envGroup, UserID: "stranger2"})
			return err
		}},
		{"search all groups", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroups(asUser(op), &pbgroup.GetGroupsReq{Pagination: envPage(1, 10)})
			return err
		}},
		{"statistics", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GroupCreateCount(asUser(op), &pbgroup.GroupCreateCountReq{Start: 1, End: 2})
			return err
		}},
		{"joined groups of somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetJoinedGroupList(asUser(op), &pbgroup.GetJoinedGroupListReq{FromUserID: "member2", Pagination: envPage(1, 10)})
			return err
		}},
		{"memberships of somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetUserInGroupMembers(asUser(op), &pbgroup.GetUserInGroupMembersReq{UserID: "member2", GroupIDs: []string{envGroup}})
			return err
		}},
		{"applications sent by somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetUserReqApplicationList(asUser(op), &pbgroup.GetUserReqApplicationListReq{UserID: "stranger2", Pagination: envPage(1, 10)})
			return err
		}},
		{"applications managed by somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupApplicationList(asUser(op), &pbgroup.GetGroupApplicationListReq{FromUserID: "admin2", Pagination: envPage(1, 10)})
			return err
		}},
		{"unhandled count of somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetGroupApplicationUnhandledCount(asUser(op), &pbgroup.GetGroupApplicationUnhandledCountReq{UserID: "admin2"})
			return err
		}},
		{"full joined ids of somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetFullJoinGroupIDs(asUser(op), &pbgroup.GetFullJoinGroupIDsReq{UserID: "member2"})
			return err
		}},
		{"incremental joined groups of somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.GetIncrementalJoinGroup(asUser(op), &pbgroup.GetIncrementalJoinGroupReq{UserID: "member2"})
			return err
		}},
	} {
		for i, op := range operators {
			t.Run(tt.name+"/"+op, func(t *testing.T) {
				e := newGroupEnv(t)
				e.addRequest("stranger2", model.GroupRequest{})
				e.db.memberVersion = map[string]*model.VersionLog{envGroup: {ID: envObjectID(1), Version: 5}}
				e.db.joinVersion = map[string]*model.VersionLog{"member2": {ID: envObjectID(2), Version: 5}}
				err := tt.call(e, op)
				if tt.codes[i] == 0 {
					require.NoError(t, err)
					return
				}
				requireEnvCode(t, tt.codes[i], err)
			})
		}
	}
}

func TestGroupQueries_RejectInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name string
		code int
		call func(e *groupEnv) error
	}{
		{"members info without users", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GetGroupMembersInfo(asUser("owner"), &pbgroup.GetGroupMembersInfoReq{GroupID: envGroup})
			return err
		}},
		{"members info without group", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GetGroupMembersInfo(asUser("owner"), &pbgroup.GetGroupMembersInfoReq{UserIDs: []string{"owner"}})
			return err
		}},
		{"groups info without groups", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GetGroupsInfo(asUser("owner"), &pbgroup.GetGroupsInfoReq{})
			return err
		}},
		{"role level without roles", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GetGroupMemberRoleLevel(asUser("owner"), &pbgroup.GetGroupMemberRoleLevelReq{GroupID: envGroup})
			return err
		}},
		{"memberships without groups", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GetUserInGroupMembers(asUser("owner"), &pbgroup.GetUserInGroupMembersReq{UserID: "owner"})
			return err
		}},
		{"abstract without groups", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GetGroupAbstractInfo(asUser("owner"), &pbgroup.GetGroupAbstractInfoReq{})
			return err
		}},
		{"abstract with a repeated group", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GetGroupAbstractInfo(asUser("owner"), &pbgroup.GetGroupAbstractInfoReq{GroupIDs: []string{envGroup, envGroup}})
			return err
		}},
		{"abstract of an unknown group", codeGroupMissing, func(e *groupEnv) error {
			_, err := e.s.GetGroupAbstractInfo(asUser(envAdmin), &pbgroup.GetGroupAbstractInfoReq{GroupIDs: []string{envGroup, "nope"}})
			return err
		}},
		{"abstract of a group without members", codeGroupMissing, func(e *groupEnv) error {
			e.addGroup("empty", nil)
			_, err := e.s.GetGroupAbstractInfo(asUser(envAdmin), &pbgroup.GetGroupAbstractInfoReq{GroupIDs: []string{"empty"}})
			return err
		}},
		{"applications of an unknown group", codeGroupMissing, func(e *groupEnv) error {
			e.addRequest("stranger1", model.GroupRequest{GroupID: "nope"})
			_, err := e.s.GetGroupApplicationList(asUser(envAdmin), &pbgroup.GetGroupApplicationListReq{FromUserID: envAdmin, GroupIDs: []string{"nope"}, Pagination: envPage(1, 10)})
			return err
		}},
		{"applications of users in an unknown group", codeGroupMissing, func(e *groupEnv) error {
			e.addRequest("stranger1", model.GroupRequest{GroupID: "nope"})
			_, err := e.s.GetGroupUsersReqApplicationList(asUser(envAdmin), &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: "nope", UserIDs: []string{"stranger1"}})
			return err
		}},
		{"group cache of an unknown group", codeNotFound, func(e *groupEnv) error {
			_, err := e.s.GetGroupInfoCache(asUser("owner"), &pbgroup.GetGroupInfoCacheReq{GroupID: "nope"})
			return err
		}},
		{"member cache of a non-member", codeNotFound, func(e *groupEnv) error {
			_, err := e.s.GetGroupMemberCache(asUser("owner"), &pbgroup.GetGroupMemberCacheReq{GroupID: envGroup, GroupMemberID: "stranger1"})
			return err
		}},
		{"statistics with start after end", codeArgs, func(e *groupEnv) error {
			_, err := e.s.GroupCreateCount(asUser(envAdmin), &pbgroup.GroupCreateCountReq{Start: 3, End: 2})
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) { requireEnvCode(t, tt.code, tt.call(newGroupEnv(t))) })
	}
}

func TestGetJoinedGroupList_Pages(t *testing.T) {
	e := newGroupEnv(t)
	e.addGroup("g2", map[string]int32{"stranger1": constant.GroupOwner, "member1": constant.GroupOrdinaryUsers})
	e.addGroup("g3", map[string]int32{"member1": constant.GroupOwner})
	e.addGroup("other", map[string]int32{"stranger1": constant.GroupOwner})
	for _, tt := range []struct {
		name string
		page *sdkws.RequestPagination
		want []string
	}{
		{"everything", envPage(1, 10), []string{envGroup, "g2", "g3"}},
		{"exactly full", envPage(1, 3), []string{envGroup, "g2", "g3"}},
		{"first page", envPage(1, 2), []string{envGroup, "g2"}},
		{"last page", envPage(2, 2), []string{"g3"}},
		{"after the last page", envPage(3, 2), []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := e.s.GetJoinedGroupList(asUser("member1"), &pbgroup.GetJoinedGroupListReq{FromUserID: "member1", Pagination: tt.page})
			require.NoError(t, err)
			require.EqualValues(t, 3, resp.Total)
			require.ElementsMatch(t, tt.want, envGroupIDs(resp.Groups))
		})
	}
	resp, err := e.s.GetJoinedGroupList(asUser("member1"), &pbgroup.GetJoinedGroupListReq{FromUserID: "member1", Pagination: envPage(2, 1)})
	require.NoError(t, err)
	require.Equal(t, "name-g2", resp.Groups[0].GroupName)
	require.Equal(t, "stranger1", resp.Groups[0].OwnerUserID)
	require.EqualValues(t, 2, resp.Groups[0].MemberCount)
}

func TestGetJoinedGroupList_NoGroups(t *testing.T) {
	resp, err := newGroupEnv(t).s.GetJoinedGroupList(asUser("stranger1"), &pbgroup.GetJoinedGroupListReq{FromUserID: "stranger1", Pagination: envPage(1, 10)})
	require.NoError(t, err)
	require.Zero(t, resp.Total)
	require.Empty(t, resp.Groups)
}

func TestGroupMemberQueries_FillNicknameFromUser(t *testing.T) {
	for name, get := range map[string]func(e *groupEnv) ([]*sdkws.GroupMemberFullInfo, error){
		"all members": func(e *groupEnv) ([]*sdkws.GroupMemberFullInfo, error) {
			resp, err := e.s.GetGroupAllMember(asUser("owner"), &pbgroup.GetGroupAllMemberReq{GroupID: envGroup})
			return resp.GetMembers(), err
		},
		"member list": func(e *groupEnv) ([]*sdkws.GroupMemberFullInfo, error) {
			resp, err := e.s.GetGroupMemberList(asUser("owner"), &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Pagination: envPage(1, 10)})
			return resp.GetMembers(), err
		},
		"members info": func(e *groupEnv) ([]*sdkws.GroupMemberFullInfo, error) {
			resp, err := e.s.GetGroupMembersInfo(asUser("owner"), &pbgroup.GetGroupMembersInfoReq{GroupID: envGroup, UserIDs: []string{"admin1", "admin2", "stranger1"}})
			return resp.GetMembers(), err
		},
		"by role": func(e *groupEnv) ([]*sdkws.GroupMemberFullInfo, error) {
			resp, err := e.s.GetGroupMemberRoleLevel(asUser("owner"), &pbgroup.GetGroupMemberRoleLevelReq{GroupID: envGroup, RoleLevels: []int32{constant.GroupAdmin}})
			return resp.GetMembers(), err
		},
		"cms": func(e *groupEnv) ([]*sdkws.GroupMemberFullInfo, error) {
			resp, err := e.s.GetGroupMembersCMS(asUser(envAdmin), &pbgroup.GetGroupMembersCMSReq{GroupID: envGroup, Pagination: envPage(1, 10)})
			return resp.GetMembers(), err
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.member(envGroup, "admin1").Nickname = "boss"
			members, err := get(e)
			require.NoError(t, err)
			byID := datautil.SliceToMap(members, (*sdkws.GroupMemberFullInfo).GetUserID)
			require.NotContains(t, byID, "stranger1")
			require.Equal(t, "boss", byID["admin1"].Nickname) // the group nickname wins
			require.Equal(t, "face-admin1", byID["admin1"].FaceURL)
			require.Equal(t, "nick-admin2", byID["admin2"].Nickname)
			require.EqualValues(t, constant.GroupAdmin, byID["admin2"].RoleLevel)
		})
	}
}

func TestGetGroupMemberList_Pages(t *testing.T) {
	e := newGroupEnv(t)
	for _, tt := range []struct {
		name string
		page *sdkws.RequestPagination
		want []string
	}{
		{"exactly full", envPage(1, 5), []string{"owner", "admin1", "admin2", "member1", "member2"}},
		{"last page", envPage(3, 2), []string{"member2"}},
		{"after the last page", envPage(4, 2), []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := e.s.GetGroupMemberList(asUser("member1"), &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Pagination: tt.page})
			require.NoError(t, err)
			require.EqualValues(t, 5, resp.Total)
			require.ElementsMatch(t, tt.want, envMemberIDs(resp.Members))
		})
	}
}

// KNOWN ISSUE, current behavior. The group id and the keyword are passed to SearchGroupMember in the wrong order, so
// it looks for nicknames like the group id in a group called like the keyword. Searching finds nobody, and because
// only the membership of GroupID is checked, the owner of a group with the id ".*" can list the members of any other
// group. GetGroupMembersCMS has the right order.
func TestKnownIssue_MemberSearchSwapsGroupAndKeyword(t *testing.T) {
	t.Run("finds nobody", func(t *testing.T) {
		e := newGroupEnv(t)
		e.db.member(envGroup, "member2").Nickname = "Bob"
		resp, err := e.s.GetGroupMemberList(asUser("member1"), &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Keyword: "Bob", Pagination: envPage(1, 10)})
		require.NoError(t, err)
		require.Empty(t, resp.Members) // should be member2
	})
	t.Run("lists the members of another group", func(t *testing.T) {
		e := newGroupEnv(t)
		_, err := e.s.CreateGroup(asUser("stranger1"), &pbgroup.CreateGroupReq{OwnerUserID: "stranger1", GroupInfo: &sdkws.GroupInfo{GroupID: ".*", GroupType: constant.WorkingGroup}})
		require.NoError(t, err)
		resp, err := e.s.GetGroupMemberList(asUser("stranger1"), &pbgroup.GetGroupMemberListReq{GroupID: ".*", Keyword: envGroup, Pagination: envPage(1, 10)})
		require.NoError(t, err)
		require.Len(t, resp.Members, 5) // stranger1 is not in g1
	})
}

func TestGetGroupMemberList_RoleFilter(t *testing.T) {
	e := newGroupEnv(t)
	for filter, want := range map[int32][]string{
		0: {"owner", "admin1", "admin2", "member1", "member2"},
		1: {"owner"},
		2: {"admin1", "admin2"},
		3: {"member1", "member2"},
		4: {"admin1", "admin2", "member1", "member2"},
		5: {"owner", "admin1", "admin2"},
	} {
		resp, err := e.s.GetGroupMemberList(asUser("member1"), &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Filter: filter, Pagination: envPage(1, 10)})
		require.NoError(t, err)
		require.EqualValues(t, len(want), resp.Total, "filter %d", filter)
		require.Equal(t, want, envMemberIDs(resp.Members), "filter %d", filter)
	}
	for page, want := range map[int32][]string{1: {"admin1", "admin2", "member1"}, 2: {"member2"}, 3: {}} {
		resp, err := e.s.GetGroupMemberList(asUser("member1"), &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Filter: 4, Pagination: envPage(page, 3)})
		require.NoError(t, err)
		require.EqualValues(t, 4, resp.Total)
		require.ElementsMatch(t, want, envMemberIDs(resp.Members), "page %d", page)
	}
	for _, call := range []string{"GetGroupRoleLevelMemberIDs", "FindGroupMembers"} {
		e := newGroupEnv(t)
		e.db.fail[call] = errEnvDown
		_, err := e.s.GetGroupMemberList(asUser(envAdmin), &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Filter: 2, Pagination: envPage(1, 10)})
		require.ErrorIs(t, err, errEnvDown)
	}
}

func TestGetGroupMembersCMS_SearchesNickname(t *testing.T) {
	e := newGroupEnv(t)
	e.db.member(envGroup, "member2").Nickname = "Bob"
	e.db.member(envGroup, "member1").Nickname = "Alice"
	resp, err := e.s.GetGroupMembersCMS(asUser(envAdmin), &pbgroup.GetGroupMembersCMSReq{GroupID: envGroup, UserName: "Bo", Pagination: envPage(1, 10)})
	require.NoError(t, err)
	require.EqualValues(t, 1, resp.Total)
	require.Equal(t, []string{"member2"}, envMemberIDs(resp.Members))
}

func TestGetGroupMemberUserIDs(t *testing.T) {
	resp, err := newGroupEnv(t).s.GetGroupMemberUserIDs(asUser("member1"), &pbgroup.GetGroupMemberUserIDsReq{GroupID: envGroup})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"owner", "admin1", "admin2", "member1", "member2"}, resp.UserIDs)
}

func TestGetUserInGroupMembers(t *testing.T) {
	e := newGroupEnv(t)
	e.addGroup("g2", map[string]int32{"member1": constant.GroupOwner})
	e.addGroup("other", map[string]int32{"owner": constant.GroupOwner})
	resp, err := e.s.GetUserInGroupMembers(asUser("member1"), &pbgroup.GetUserInGroupMembersReq{UserID: "member1", GroupIDs: []string{envGroup, "g2", "other"}})
	require.NoError(t, err)
	require.Len(t, resp.Members, 2)
	require.Equal(t, envGroup, resp.Members[0].GroupID)
	require.EqualValues(t, constant.GroupOwner, resp.Members[1].RoleLevel)
	require.Equal(t, "nick-member1", resp.Members[1].Nickname)
}

func TestGetGroupsInfo(t *testing.T) {
	e := newGroupEnv(t)
	resp, err := e.s.GetGroupsInfo(asUser("stranger1"), &pbgroup.GetGroupsInfoReq{GroupIDs: []string{envGroup, "nope"}})
	require.NoError(t, err)
	require.Len(t, resp.GroupInfos, 1) // unknown groups are left out
	require.Equal(t, "name-g1", resp.GroupInfos[0].GroupName)
	require.Equal(t, "owner", resp.GroupInfos[0].OwnerUserID)
	require.EqualValues(t, 5, resp.GroupInfos[0].MemberCount)
	require.EqualValues(t, 1000, resp.GroupInfos[0].CreateTime)
}

func TestGetGroupAbstractInfo(t *testing.T) {
	resp, err := newGroupEnv(t).s.GetGroupAbstractInfo(asUser("member1"), &pbgroup.GetGroupAbstractInfoReq{GroupIDs: []string{envGroup}})
	require.NoError(t, err)
	require.Len(t, resp.GroupAbstractInfos, 1)
	require.Equal(t, envGroup, resp.GroupAbstractInfos[0].GroupID)
	require.EqualValues(t, 5, resp.GroupAbstractInfos[0].GroupMemberNumber)
	require.EqualValues(t, 77, resp.GroupAbstractInfos[0].GroupMemberListHash)
}

func TestGetGroups(t *testing.T) {
	e := newGroupEnv(t)
	e.addGroup("g2", map[string]int32{"stranger1": constant.GroupOwner})
	for _, tt := range []struct {
		name string
		req  *pbgroup.GetGroupsReq
		want []string
		all  uint32
	}{
		{"by id", &pbgroup.GetGroupsReq{GroupID: "g2", GroupName: "ignored", Pagination: envPage(1, 10)}, []string{"g2"}, 1},
		{"unknown id", &pbgroup.GetGroupsReq{GroupID: "nope", Pagination: envPage(1, 10)}, []string{}, 0},
		{"by name", &pbgroup.GetGroupsReq{GroupName: "g1", Pagination: envPage(1, 10)}, []string{envGroup}, 1},
		{"second page", &pbgroup.GetGroupsReq{GroupName: "name", Pagination: envPage(2, 1)}, []string{"g2"}, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := e.s.GetGroups(asUser(envAdmin), tt.req)
			require.NoError(t, err)
			require.Equal(t, tt.all, resp.Total)
			require.Equal(t, tt.want, datautil.Slice(resp.Groups, func(g *pbgroup.CMSGroup) string { return g.GroupInfo.GroupID }))
			for _, g := range resp.Groups {
				require.Equal(t, g.GroupInfo.OwnerUserID, g.GroupOwnerUserID)
				require.NotEmpty(t, g.GroupOwnerUserID)
				require.NotZero(t, g.GroupInfo.MemberCount)
			}
		})
	}
}

func TestGetGroups_OwnerName(t *testing.T) {
	e := newGroupEnv(t)
	for nickname, want := range map[string]string{"": "nick-owner", "boss": "boss"} {
		e.db.member(envGroup, "owner").Nickname = nickname
		resp, err := e.s.GetGroups(asUser(envAdmin), &pbgroup.GetGroupsReq{GroupID: envGroup, Pagination: envPage(1, 10)})
		require.NoError(t, err)
		require.Equal(t, "owner", resp.Groups[0].GroupOwnerUserID)
		require.Equal(t, want, resp.Groups[0].GroupOwnerUserName)
	}
}

func TestGroupCacheQueries(t *testing.T) {
	e := newGroupEnv(t)
	// Used by other services, any caller may read the group itself.
	info, err := e.s.GetGroupInfoCache(asUser("stranger1"), &pbgroup.GetGroupInfoCacheReq{GroupID: envGroup})
	require.NoError(t, err)
	require.Equal(t, "name-g1", info.GroupInfo.GroupName)
	member, err := e.s.GetGroupMemberCache(asUser("member1"), &pbgroup.GetGroupMemberCacheReq{GroupID: envGroup, GroupMemberID: "admin1"})
	require.NoError(t, err)
	require.Equal(t, "admin1", member.Member.UserID)
	require.EqualValues(t, constant.GroupAdmin, member.Member.RoleLevel)
}

func envRequestUsers(requests []*sdkws.GroupRequest) []string {
	return datautil.Slice(requests, func(r *sdkws.GroupRequest) string { return r.UserInfo.GetUserID() })
}

func TestGetGroupApplicationList(t *testing.T) {
	setup := func(t *testing.T) *groupEnv {
		e := newGroupEnv(t)
		e.addGroup("g2", map[string]int32{"admin1": constant.GroupOwner})
		e.addGroup("g3", map[string]int32{"owner": constant.GroupOwner, "admin1": constant.GroupOrdinaryUsers})
		e.addRequest("stranger1", model.GroupRequest{ReqMsg: "hi", JoinSource: constant.JoinBySearch})
		e.addRequest("stranger2", model.GroupRequest{HandleResult: constant.GroupResponseRefuse})
		e.addRequest("member1", model.GroupRequest{GroupID: "g2", InviterUserID: "admin1"})
		e.addRequest("member2", model.GroupRequest{GroupID: "g3"})
		return e
	}
	for _, tt := range []struct {
		name  string
		req   *pbgroup.GetGroupApplicationListReq
		total uint32
		want  []string
	}{
		{"all managed groups", &pbgroup.GetGroupApplicationListReq{Pagination: envPage(1, 10)}, 3, []string{"stranger1", "stranger2", "member1"}},
		{"one group, given twice", &pbgroup.GetGroupApplicationListReq{GroupIDs: []string{"g2", "g2"}, Pagination: envPage(1, 10)}, 1, []string{"member1"}},
		{"unhandled", &pbgroup.GetGroupApplicationListReq{HandleResults: []int32{0}, Pagination: envPage(1, 10)}, 2, []string{"stranger1", "member1"}},
		{"refused", &pbgroup.GetGroupApplicationListReq{HandleResults: []int32{-1}, Pagination: envPage(1, 10)}, 1, []string{"stranger2"}},
		{"last page", &pbgroup.GetGroupApplicationListReq{Pagination: envPage(2, 2)}, 3, []string{"member1"}},
		{"after the last page", &pbgroup.GetGroupApplicationListReq{Pagination: envPage(3, 2)}, 3, []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.req.FromUserID = "admin1"
			resp, err := setup(t).s.GetGroupApplicationList(asUser("admin1"), tt.req)
			require.NoError(t, err)
			require.Equal(t, tt.total, resp.Total)
			require.Equal(t, tt.want, envRequestUsers(resp.GroupRequests))
		})
	}
	t.Run("details", func(t *testing.T) {
		resp, err := setup(t).s.GetGroupApplicationList(asUser("admin1"), &pbgroup.GetGroupApplicationListReq{FromUserID: "admin1", Pagination: envPage(1, 1)})
		require.NoError(t, err)
		r := resp.GroupRequests[0]
		require.Equal(t, "nick-stranger1", r.UserInfo.Nickname)
		require.Equal(t, "hi", r.ReqMsg)
		require.EqualValues(t, constant.JoinBySearch, r.JoinSource)
		require.EqualValues(t, 5000, r.ReqTime)
		require.Equal(t, "owner", r.GroupInfo.OwnerUserID)
		require.EqualValues(t, 5, r.GroupInfo.MemberCount)
	})
	t.Run("user manages no group", func(t *testing.T) {
		resp, err := setup(t).s.GetGroupApplicationList(asUser("member1"), &pbgroup.GetGroupApplicationListReq{FromUserID: "member1", Pagination: envPage(1, 10)})
		require.NoError(t, err)
		require.Zero(t, resp.Total)
		require.Empty(t, resp.GroupRequests)
	})
	t.Run("one of the groups is not managed", func(t *testing.T) {
		_, err := setup(t).s.GetGroupApplicationList(asUser("admin1"), &pbgroup.GetGroupApplicationListReq{FromUserID: "admin1", GroupIDs: []string{envGroup, "g3"}, Pagination: envPage(1, 10)})
		requireEnvCode(t, codeNoPermission, err)
	})
}

func TestGetUserReqApplicationList(t *testing.T) {
	e := newGroupEnv(t)
	e.addGroup("g2", map[string]int32{"member1": constant.GroupOwner})
	e.addRequest("stranger1", model.GroupRequest{ReqMsg: "one"})
	e.addRequest("stranger1", model.GroupRequest{GroupID: "g2", HandleResult: constant.GroupResponseAgree})
	e.addRequest("stranger2", model.GroupRequest{})
	for _, tt := range []struct {
		name  string
		req   *pbgroup.GetUserReqApplicationListReq
		total uint32
		want  []string
	}{
		{"all", &pbgroup.GetUserReqApplicationListReq{Pagination: envPage(1, 10)}, 2, []string{envGroup, "g2"}},
		{"one group", &pbgroup.GetUserReqApplicationListReq{GroupIDs: []string{"g2"}, Pagination: envPage(1, 10)}, 1, []string{"g2"}},
		{"unhandled", &pbgroup.GetUserReqApplicationListReq{HandleResults: []int32{0}, Pagination: envPage(1, 10)}, 1, []string{envGroup}},
		{"last page", &pbgroup.GetUserReqApplicationListReq{Pagination: envPage(2, 1)}, 2, []string{"g2"}},
		{"after the last page", &pbgroup.GetUserReqApplicationListReq{Pagination: envPage(3, 1)}, 2, []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.req.UserID = "stranger1"
			resp, err := e.s.GetUserReqApplicationList(asUser("stranger1"), tt.req)
			require.NoError(t, err)
			require.Equal(t, tt.total, resp.Total)
			got := []string{}
			for _, r := range resp.GroupRequests {
				got = append(got, r.GroupInfo.GroupID)
				require.Equal(t, "stranger1", r.UserInfo.UserID)
				require.NotEmpty(t, r.GroupInfo.OwnerUserID)
				require.NotZero(t, r.GroupInfo.MemberCount)
			}
			require.Equal(t, tt.want, got)
		})
	}
	t.Run("unknown user", func(t *testing.T) {
		_, err := e.s.GetUserReqApplicationList(asUser(envAdmin), &pbgroup.GetUserReqApplicationListReq{UserID: "nobody", Pagination: envPage(1, 10)})
		requireEnvCode(t, codeNotFound, err)
	})
}

func TestGetGroupUsersReqApplicationList(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("stranger1", model.GroupRequest{ReqMsg: "one"})
	e.addRequest("stranger2", model.GroupRequest{ReqMsg: "two"})
	resp, err := e.s.GetGroupUsersReqApplicationList(asUser("admin1"), &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: envGroup, UserIDs: []string{"stranger2", "member1"}})
	require.NoError(t, err)
	require.EqualValues(t, 1, resp.Total)
	require.Equal(t, "two", resp.GroupRequests[0].ReqMsg)
	require.Equal(t, "owner", resp.GroupRequests[0].GroupInfo.OwnerUserID)
	require.EqualValues(t, 5, resp.GroupRequests[0].GroupInfo.MemberCount)

	resp, err = e.s.GetGroupUsersReqApplicationList(asUser("admin1"), &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: envGroup, UserIDs: []string{"member1"}})
	require.NoError(t, err)
	require.Zero(t, resp.Total)
	require.Empty(t, resp.GroupRequests)
}

// KNOWN ISSUE, current behavior. The check for a known user is inverted, so the applications never say who applied.
// UserInfo should have the user.
func TestKnownIssue_ApplicationsOfUsersLackTheUser(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("stranger1", model.GroupRequest{})
	resp, err := e.s.GetGroupUsersReqApplicationList(asUser("admin1"), &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: envGroup, UserIDs: []string{"stranger1"}})
	require.NoError(t, err)
	require.Len(t, resp.GroupRequests, 1)
	require.Nil(t, resp.GroupRequests[0].UserInfo)
}

func TestGetSpecifiedUserGroupRequestInfo(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("stranger1", model.GroupRequest{ReqMsg: "hi"})
	for _, op := range []string{"stranger1", "owner", "admin2", envAdmin} {
		t.Run(op, func(t *testing.T) {
			resp, err := e.s.GetSpecifiedUserGroupRequestInfo(asUser(op), &pbgroup.GetSpecifiedUserGroupRequestInfoReq{GroupID: envGroup, UserID: "stranger1"})
			require.NoError(t, err)
			require.EqualValues(t, 1, resp.Total)
			require.Equal(t, "hi", resp.GroupRequests[0].ReqMsg)
			require.Equal(t, "nick-stranger1", resp.GroupRequests[0].UserInfo.Nickname)
			require.Equal(t, "owner", resp.GroupRequests[0].GroupInfo.OwnerUserID)
			require.EqualValues(t, 5, resp.GroupRequests[0].GroupInfo.MemberCount)
		})
	}
	t.Run("no application", func(t *testing.T) {
		resp, err := e.s.GetSpecifiedUserGroupRequestInfo(asUser("stranger2"), &pbgroup.GetSpecifiedUserGroupRequestInfoReq{GroupID: envGroup, UserID: "stranger2"})
		require.NoError(t, err)
		require.Zero(t, resp.Total)
	})
}

// KNOWN ISSUE, current behavior. Asking for the application of somebody else in a group without owner, for example one
// that does not exist, panics. It should answer an error like ErrGroupIDNotFound.
func TestKnownIssue_RequestInfoPanicsWithoutOwner(t *testing.T) {
	e := newGroupEnv(t)
	require.Panics(t, func() {
		_, _ = e.s.GetSpecifiedUserGroupRequestInfo(asUser("member1"), &pbgroup.GetSpecifiedUserGroupRequestInfoReq{GroupID: "nope", UserID: "stranger1"})
	})
}

func TestGetGroupApplicationUnhandledCount(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("stranger1", model.GroupRequest{ReqTime: time.UnixMilli(1000)})
	e.addRequest("stranger2", model.GroupRequest{ReqTime: time.UnixMilli(3000)})
	e.addRequest("handled", model.GroupRequest{ReqTime: time.UnixMilli(3000), HandleResult: 1})
	for _, tt := range []struct {
		name, user string
		since      int64
		want       int64
	}{
		{"owner", "owner", 0, 2},
		{"since the last look", "admin1", 1000, 1},
		{"member manages nothing", "member1", 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := e.s.GetGroupApplicationUnhandledCount(asUser(tt.user), &pbgroup.GetGroupApplicationUnhandledCountReq{UserID: tt.user, Time: tt.since})
			require.NoError(t, err)
			require.Equal(t, tt.want, resp.Count)
			require.Equal(t, tt.since, e.db.countSince)
		})
	}
}

func TestGroupCreateCount(t *testing.T) {
	e := newGroupEnv(t)
	resp, err := e.s.GroupCreateCount(asUser(envAdmin), &pbgroup.GroupCreateCountReq{Start: 5000, End: 5000})
	require.NoError(t, err)
	require.EqualValues(t, 10, resp.Total)
	require.EqualValues(t, 4, resp.Before)
	require.Equal(t, map[string]int64{"2026-01-01": 6}, resp.Count)
	require.Len(t, e.db.countBefore, 2)
	require.Nil(t, e.db.countBefore[0])
	require.EqualValues(t, 5000, e.db.countBefore[1].UnixMilli())
}

// A failing database or user service must surface as an error, never as an empty result.
func TestGroupQueries_DependencyFails(t *testing.T) {
	ctx, admin := asUser("member1"), asUser(envAdmin)
	for _, tt := range []struct {
		name  string
		call  func(e *groupEnv) error
		fails []string
	}{
		{"joined groups", func(e *groupEnv) error {
			_, err := e.s.GetJoinedGroupList(ctx, &pbgroup.GetJoinedGroupListReq{FromUserID: "member1", Pagination: envPage(1, 10)})
			return err
		}, []string{"PageGetJoinGroup", "FindGroup", "MapGroupMemberNum", "FindGroupsOwner", "users"}},
		{"all members", func(e *groupEnv) error {
			_, err := e.s.GetGroupAllMember(ctx, &pbgroup.GetGroupAllMemberReq{GroupID: envGroup})
			return err
		}, []string{"FindGroupMemberAll", "users"}},
		{"member list", func(e *groupEnv) error {
			_, err := e.s.GetGroupMemberList(ctx, &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Pagination: envPage(1, 10)})
			return err
		}, []string{"FindGroupMembers", "PageGetGroupMember", "users"}},
		{"member search", func(e *groupEnv) error {
			_, err := e.s.GetGroupMemberList(ctx, &pbgroup.GetGroupMemberListReq{GroupID: envGroup, Keyword: "x", Pagination: envPage(1, 10)})
			return err
		}, []string{"SearchGroupMember"}},
		{"members info", func(e *groupEnv) error {
			_, err := e.s.GetGroupMembersInfo(admin, &pbgroup.GetGroupMembersInfoReq{GroupID: envGroup, UserIDs: []string{"owner"}})
			return err
		}, []string{"FindGroupMembers", "users"}},
		{"members cms", func(e *groupEnv) error {
			_, err := e.s.GetGroupMembersCMS(admin, &pbgroup.GetGroupMembersCMSReq{GroupID: envGroup, Pagination: envPage(1, 10)})
			return err
		}, []string{"SearchGroupMember", "users"}},
		{"members by role", func(e *groupEnv) error {
			_, err := e.s.GetGroupMemberRoleLevel(admin, &pbgroup.GetGroupMemberRoleLevelReq{GroupID: envGroup, RoleLevels: []int32{100}})
			return err
		}, []string{"FindGroupMemberRoleLevels", "users"}},
		{"member ids", func(e *groupEnv) error {
			_, err := e.s.GetGroupMemberUserIDs(admin, &pbgroup.GetGroupMemberUserIDsReq{GroupID: envGroup})
			return err
		}, []string{"FindGroupMemberUserID"}},
		{"memberships", func(e *groupEnv) error {
			_, err := e.s.GetUserInGroupMembers(ctx, &pbgroup.GetUserInGroupMembersReq{UserID: "member1", GroupIDs: []string{envGroup}})
			return err
		}, []string{"FindGroupMemberUser", "users"}},
		{"groups info", func(e *groupEnv) error {
			_, err := e.s.GetGroupsInfo(ctx, &pbgroup.GetGroupsInfoReq{GroupIDs: []string{envGroup}})
			return err
		}, []string{"FindGroup", "MapGroupMemberNum", "FindGroupsOwner", "users"}},
		{"abstract", func(e *groupEnv) error {
			_, err := e.s.GetGroupAbstractInfo(ctx, &pbgroup.GetGroupAbstractInfoReq{GroupIDs: []string{envGroup}})
			return err
		}, []string{"FindGroupMembers", "FindGroup", "MapGroupMemberUserID"}},
		{"groups by id", func(e *groupEnv) error {
			_, err := e.s.GetGroups(admin, &pbgroup.GetGroupsReq{GroupID: envGroup})
			return err
		}, []string{"FindGroup", "FindGroupsOwner", "MapGroupMemberNum"}},
		{"groups by name", func(e *groupEnv) error {
			_, err := e.s.GetGroups(admin, &pbgroup.GetGroupsReq{Pagination: envPage(1, 10)})
			return err
		}, []string{"SearchGroup"}},
		{"managed applications", func(e *groupEnv) error {
			_, err := e.s.GetGroupApplicationList(asUser("owner"), &pbgroup.GetGroupApplicationListReq{FromUserID: "owner", Pagination: envPage(1, 10)})
			return err
		}, []string{"FindUserManagedGroupID", "PageGroupRequest", "users", "FindGroup", "MapGroupMemberNum", "FindGroupsOwner"}},
		{"sent applications", func(e *groupEnv) error {
			_, err := e.s.GetUserReqApplicationList(asUser("stranger1"), &pbgroup.GetUserReqApplicationListReq{UserID: "stranger1", Pagination: envPage(1, 10)})
			return err
		}, []string{"users", "PageGroupRequestUser", "FindGroup", "FindGroupsOwner", "MapGroupMemberNum"}},
		{"applications of users", func(e *groupEnv) error {
			_, err := e.s.GetGroupUsersReqApplicationList(asUser("owner"), &pbgroup.GetGroupUsersReqApplicationListReq{GroupID: envGroup, UserIDs: []string{"stranger1"}})
			return err
		}, []string{"FindGroupMembers", "FindGroupRequests", "FindGroup", "users", "FindGroupsOwner", "MapGroupMemberNum"}},
		{"application of one user", func(e *groupEnv) error {
			_, err := e.s.GetSpecifiedUserGroupRequestInfo(asUser("owner"), &pbgroup.GetSpecifiedUserGroupRequestInfoReq{GroupID: envGroup, UserID: "stranger1"})
			return err
		}, []string{"FindGroupsOwner", "GetGroupRoleLevelMemberIDs", "FindGroupRequests", "FindGroup", "users", "MapGroupMemberNum"}},
		{"unhandled count", func(e *groupEnv) error {
			_, err := e.s.GetGroupApplicationUnhandledCount(asUser("owner"), &pbgroup.GetGroupApplicationUnhandledCountReq{UserID: "owner"})
			return err
		}, []string{"FindUserManagedGroupID", "GetGroupApplicationUnhandledCount"}},
		{"statistics", func(e *groupEnv) error {
			_, err := e.s.GroupCreateCount(admin, &pbgroup.GroupCreateCountReq{Start: 1, End: 2})
			return err
		}, []string{"CountTotal", "CountRangeEverydayTotal"}},
		{"statistics before the start", func(e *groupEnv) error {
			e.db.failAt["CountTotal"] = 2
			_, err := e.s.GroupCreateCount(admin, &pbgroup.GroupCreateCountReq{Start: 1, End: 2})
			return err
		}, []string{"CountTotal"}},
		{"group cache", func(e *groupEnv) error {
			_, err := e.s.GetGroupInfoCache(ctx, &pbgroup.GetGroupInfoCacheReq{GroupID: envGroup})
			return err
		}, []string{"TakeGroup"}},
		{"member cache", func(e *groupEnv) error {
			_, err := e.s.GetGroupMemberCache(ctx, &pbgroup.GetGroupMemberCacheReq{GroupID: envGroup, GroupMemberID: "owner"})
			return err
		}, []string{"FindGroupMembers", "TakeGroupMember"}},
	} {
		for _, dependency := range tt.fails {
			t.Run(tt.name+"/"+dependency, func(t *testing.T) {
				e := newGroupEnv(t)
				e.addRequest("stranger1", model.GroupRequest{})
				if dependency == "users" {
					e.users.err = errEnvDown
				} else {
					e.db.fail[dependency] = errEnvDown
				}
				require.ErrorIs(t, tt.call(e), errEnvDown)
			})
		}
	}
}
