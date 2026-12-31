package group

import (
	"fmt"
	"testing"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/util/hashutil"
)

// newSyncEnv has version 5 for the members of g1 and for the groups of member1.
func newSyncEnv(t *testing.T) *groupEnv {
	e := newGroupEnv(t)
	e.db.memberVersion = map[string]*model.VersionLog{envGroup: {ID: envObjectID(1), DID: envGroup, Version: 5}}
	e.db.joinVersion = map[string]*model.VersionLog{"member1": {ID: envObjectID(2), DID: "member1", Version: 5}}
	return e
}

func envLogs(id byte, version uint, elems ...model.VersionLogElem) *model.VersionLog {
	return &model.VersionLog{ID: envObjectID(id), Version: version, Logs: elems, LogLen: len(elems)}
}

func envMemberSync(e *groupEnv, versionID string, version uint64) (*pbgroup.GetIncrementalGroupMemberResp, error) {
	return e.s.GetIncrementalGroupMember(asUser("member1"), &pbgroup.GetIncrementalGroupMemberReq{GroupID: envGroup, VersionID: versionID, Version: version})
}

func TestGetFullGroupMemberUserIDs(t *testing.T) {
	e := newSyncEnv(t)
	ids := e.db.userIDs(envGroup)
	for _, tt := range []struct {
		name  string
		hash  uint64
		equal bool
	}{{"client has nothing", 0, false}, {"client is out of date", 1, false}, {"client has the same list", hashutil.IdHash(ids), true}} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := e.s.GetFullGroupMemberUserIDs(asUser("member1"), &pbgroup.GetFullGroupMemberUserIDsReq{GroupID: envGroup, IdHash: tt.hash})
			require.NoError(t, err)
			require.EqualValues(t, 5, resp.Version)
			require.Equal(t, envObjectID(1).Hex(), resp.VersionID)
			require.Equal(t, tt.equal, resp.Equal)
			if tt.equal {
				require.Empty(t, resp.UserIDs)
			} else {
				require.Equal(t, ids, resp.UserIDs)
			}
		})
	}
}

func TestGetFullJoinGroupIDs(t *testing.T) {
	e := newSyncEnv(t)
	e.addGroup("g2", map[string]int32{"member1": constant.GroupOwner})
	ids := []string{envGroup, "g2"}
	for _, tt := range []struct {
		name  string
		hash  uint64
		equal bool
	}{{"client has nothing", 0, false}, {"client is out of date", 1, false}, {"client has the same list", hashutil.IdHash(ids), true}} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := e.s.GetFullJoinGroupIDs(asUser("member1"), &pbgroup.GetFullJoinGroupIDsReq{UserID: "member1", IdHash: tt.hash})
			require.NoError(t, err)
			require.EqualValues(t, 5, resp.Version)
			require.Equal(t, envObjectID(2).Hex(), resp.VersionID)
			require.Equal(t, tt.equal, resp.Equal)
			if tt.equal {
				require.Empty(t, resp.GroupIDs)
			} else {
				require.Equal(t, ids, resp.GroupIDs)
			}
		})
	}
}

func TestGetIncrementalGroupMember_Changes(t *testing.T) {
	e := newSyncEnv(t)
	e.db.memberLogs = map[string]*model.VersionLog{envGroup: envLogs(1, 5,
		model.VersionLogElem{EID: "member2", State: model.VersionStateInsert, Version: 4},
		model.VersionLogElem{EID: "gone", State: model.VersionStateDelete, Version: 4},
		model.VersionLogElem{EID: "admin1", State: model.VersionStateUpdate, Version: 5},
	)}
	resp, err := envMemberSync(e, envObjectID(1).Hex(), 3)
	require.NoError(t, err)
	require.False(t, resp.Full)
	require.EqualValues(t, 5, resp.Version)
	require.Equal(t, envObjectID(1).Hex(), resp.VersionID)
	require.Equal(t, []string{"member2"}, envMemberIDs(resp.Insert))
	require.Equal(t, "nick-member2", resp.Insert[0].Nickname)
	require.Equal(t, []string{"gone"}, resp.Delete)
	require.Equal(t, []string{"admin1"}, envMemberIDs(resp.Update))
	require.Zero(t, resp.SortVersion)
	require.Equal(t, "owner", resp.Group.OwnerUserID) // the member count may have changed
	require.EqualValues(t, 5, resp.Group.MemberCount)
	require.Len(t, e.db.logQueries, 1)
	require.Equal(t, envGroup, e.db.logQueries[0].Key)
	require.EqualValues(t, 3, e.db.logQueries[0].Version)
}

// Two special entries stand for the group itself and for the order of the members. They are no members.
func TestGetIncrementalGroupMember_SpecialEntries(t *testing.T) {
	groupChange := model.VersionLogElem{EID: model.VersionGroupChangeID, State: model.VersionStateUpdate, Version: 4}
	sortChange := model.VersionLogElem{EID: model.VersionSortChangeID, State: model.VersionStateUpdate, Version: 5}
	for _, tt := range []struct {
		name  string
		logs  []model.VersionLogElem
		group bool
		sort  uint64
	}{
		{"group", []model.VersionLogElem{groupChange}, true, 0},
		{"order", []model.VersionLogElem{sortChange}, false, 5},
		{"both", []model.VersionLogElem{groupChange, sortChange}, true, 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newSyncEnv(t)
			e.db.memberLogs = map[string]*model.VersionLog{envGroup: envLogs(1, 5, tt.logs...)}
			resp, err := envMemberSync(e, envObjectID(1).Hex(), 3)
			require.NoError(t, err)
			require.False(t, resp.Full)
			require.Empty(t, resp.Insert)
			require.Empty(t, resp.Update)
			require.Empty(t, resp.Delete)
			require.Equal(t, tt.group, resp.Group != nil)
			require.Equal(t, tt.sort, resp.SortVersion)
		})
	}
}

func TestGetIncrementalGroupMember_UpToDate(t *testing.T) {
	e := newSyncEnv(t)
	resp, err := envMemberSync(e, envObjectID(1).Hex(), 5)
	require.NoError(t, err)
	require.False(t, resp.Full)
	require.Nil(t, resp.Group)
	require.EqualValues(t, 5, resp.Version)
	require.Empty(t, e.db.logQueries)
}

func TestGetIncrementalGroupMember_FullSync(t *testing.T) {
	change := model.VersionLogElem{EID: "member2", State: model.VersionStateUpdate, Version: 5}
	truncated := envLogs(1, 5, change)
	truncated.LogLen = 300
	for _, tt := range []struct {
		name      string
		versionID string
		version   uint64
		logs      *model.VersionLog
	}{
		{"first sync", "", 0, nil},
		{"broken version id", "xyz", 3, nil},
		{"version id was replaced", envObjectID(9).Hex(), 3, nil},
		{"too many changes", envObjectID(1).Hex(), 3, truncated},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newSyncEnv(t)
			e.db.memberLogs = map[string]*model.VersionLog{envGroup: tt.logs}
			resp, err := envMemberSync(e, tt.versionID, tt.version)
			require.NoError(t, err)
			require.True(t, resp.Full)
			require.Empty(t, resp.Update) // the client asks for the full list separately
			require.EqualValues(t, 5, resp.Version)
			require.Equal(t, "name-g1", resp.Group.GroupName)
		})
	}
}

func TestGetIncrementalGroupMember_RejectsUnavailableGroup(t *testing.T) {
	e := newSyncEnv(t)
	e.db.group(envGroup).Status = constant.GroupStatusDismissed
	_, err := envMemberSync(e, "", 0)
	requireEnvCode(t, codeDismissed, err)
	_, err = e.s.GetIncrementalGroupMember(asUser(envAdmin), &pbgroup.GetIncrementalGroupMemberReq{GroupID: "nope"})
	requireEnvCode(t, codeNotFound, err)
}

func TestGetIncrementalJoinGroup(t *testing.T) {
	e := newSyncEnv(t)
	e.addGroup("g2", map[string]int32{"owner": constant.GroupOwner, "member1": constant.GroupOrdinaryUsers})
	e.db.joinLogs = map[string]*model.VersionLog{"member1": envLogs(2, 5,
		model.VersionLogElem{EID: "g2", State: model.VersionStateInsert, Version: 4},
		model.VersionLogElem{EID: envGroup, State: model.VersionStateUpdate, Version: 5},
		model.VersionLogElem{EID: "left", State: model.VersionStateDelete, Version: 5},
	)}
	get := func(versionID string, version uint64) *pbgroup.GetIncrementalJoinGroupResp {
		resp, err := e.s.GetIncrementalJoinGroup(asUser("member1"), &pbgroup.GetIncrementalJoinGroupReq{UserID: "member1", VersionID: versionID, Version: version})
		require.NoError(t, err)
		require.EqualValues(t, 5, resp.Version)
		require.Equal(t, envObjectID(2).Hex(), resp.VersionID)
		return resp
	}
	resp := get(envObjectID(2).Hex(), 3)
	require.False(t, resp.Full)
	require.Equal(t, []string{"g2"}, envGroupIDs(resp.Insert))
	require.Equal(t, "owner", resp.Insert[0].OwnerUserID)
	require.EqualValues(t, 2, resp.Insert[0].MemberCount)
	require.Equal(t, []string{envGroup}, envGroupIDs(resp.Update))
	require.Equal(t, []string{"left"}, resp.Delete)

	resp = get(envObjectID(2).Hex(), 5)
	require.False(t, resp.Full)
	require.Empty(t, resp.Insert)
	require.True(t, get("", 0).Full)
}

func TestBatchGetIncrementalGroupMember(t *testing.T) {
	batch := func(e *groupEnv, groupIDs ...string) (map[string]*pbgroup.GetIncrementalGroupMemberResp, error) {
		req := &pbgroup.BatchGetIncrementalGroupMemberReq{UserID: "member1"}
		for _, id := range groupIDs {
			req.ReqList = append(req.ReqList, &pbgroup.GetIncrementalGroupMemberReq{GroupID: id, VersionID: envObjectID(1).Hex(), Version: 1})
		}
		resp, err := e.s.BatchGetIncrementalGroupMember(asUser("member1"), req)
		return resp.GetRespList(), err
	}
	// setup adds groups a, b and c, each with n changed members.
	setup := func(t *testing.T, n int) *groupEnv {
		e := newSyncEnv(t)
		e.db.memberLogs = map[string]*model.VersionLog{}
		var elems []model.VersionLogElem
		for i := range n {
			elems = append(elems, model.VersionLogElem{EID: fmt.Sprint(i), State: model.VersionStateDelete, Version: 5})
		}
		for _, id := range []string{"a", "b", "c"} {
			e.addGroup(id, map[string]int32{"owner": constant.GroupOwner, "member1": constant.GroupOrdinaryUsers})
			e.db.memberVersion[id] = envLogs(1, 5)
			e.db.memberLogs[id] = envLogs(1, 5, elems...)
		}
		return e
	}
	t.Run("nothing requested", func(t *testing.T) {
		resp, err := batch(setup(t, 1))
		require.NoError(t, err)
		require.Empty(t, resp)
	})
	t.Run("a repeated group is read once", func(t *testing.T) {
		e := setup(t, 1)
		resp, err := batch(e, "a", "b", "a")
		require.NoError(t, err)
		require.Len(t, resp, 2)
		require.Equal(t, []string{"0"}, resp["a"].Delete)
		require.Len(t, e.db.logQueries, 2)
	})
	t.Run("dismissed groups are left out", func(t *testing.T) {
		e := setup(t, 1)
		e.db.group("a").Status = constant.GroupStatusDismissed
		resp, err := batch(e, "a", "b")
		require.NoError(t, err)
		require.Len(t, resp, 1)
		require.Contains(t, resp, "b")
	})
	// The client asks again for the groups that are missing in the answer.
	t.Run("stops at the size limit", func(t *testing.T) {
		for changes, groups := range map[int]int{100: 3, 250: 2, 500: 1} {
			resp, err := batch(setup(t, changes), "a", "b", "c")
			require.NoError(t, err)
			require.Len(t, resp, groups, "%d changes for each group", changes)
		}
	})
	t.Run("a group the user is not in fails the batch", func(t *testing.T) {
		e := setup(t, 1)
		e.addGroup("foreign", map[string]int32{"owner": constant.GroupOwner})
		_, err := batch(e, "a", "foreign")
		requireEnvCode(t, codeNoPermission, err)
	})
}

func TestGroupSync_DependencyFails(t *testing.T) {
	ctx := asUser("member1")
	full := func(e *groupEnv) error { _, err := envMemberSync(e, "", 0); return err }
	changed := func(e *groupEnv) error { _, err := envMemberSync(e, envObjectID(1).Hex(), 3); return err }
	for _, tt := range []struct {
		name  string
		call  func(e *groupEnv) error
		fails []string
	}{
		{"full member ids", func(e *groupEnv) error {
			_, err := e.s.GetFullGroupMemberUserIDs(ctx, &pbgroup.GetFullGroupMemberUserIDsReq{GroupID: envGroup})
			return err
		}, []string{"FindGroupMemberUserID", "FindMaxGroupMemberVersionCache"}},
		{"full joined ids", func(e *groupEnv) error {
			_, err := e.s.GetFullJoinGroupIDs(ctx, &pbgroup.GetFullJoinGroupIDsReq{UserID: "member1"})
			return err
		}, []string{"FindMaxJoinGroupVersionCache", "FindJoinGroupID"}},
		{"members, full", full, []string{"FindGroupMembers", "TakeGroup", "FindMaxGroupMemberVersionCache", "FindGroupMemberNum", "TakeGroupOwner"}},
		{"members, changes", changed, []string{"FindMemberIncrVersion", "users"}},
		{"joined groups", func(e *groupEnv) error {
			_, err := e.s.GetIncrementalJoinGroup(ctx, &pbgroup.GetIncrementalJoinGroupReq{UserID: "member1", VersionID: envObjectID(2).Hex(), Version: 3})
			return err
		}, []string{"FindMaxJoinGroupVersionCache", "FindJoinIncrVersion", "FindGroup"}},
	} {
		for _, dependency := range tt.fails {
			t.Run(tt.name+"/"+dependency, func(t *testing.T) {
				e := newSyncEnv(t)
				e.db.memberLogs = map[string]*model.VersionLog{envGroup: envLogs(1, 5, model.VersionLogElem{EID: "admin1", State: model.VersionStateUpdate, Version: 5})}
				e.db.joinLogs = map[string]*model.VersionLog{"member1": envLogs(2, 5, model.VersionLogElem{EID: envGroup, State: model.VersionStateInsert, Version: 5})}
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

// Members without own group nickname and face show those of the user, so these groups must hear about a change.
func TestNotificationUserInfoUpdate(t *testing.T) {
	setup := func(t *testing.T) *groupEnv {
		e := newGroupEnv(t)
		for _, id := range []string{"both", "nickname", "face"} {
			e.addGroup(id, map[string]int32{"owner": constant.GroupOwner, "member1": constant.GroupOrdinaryUsers})
			m := e.db.member(id, "member1")
			if id != "face" {
				m.Nickname = "own"
			}
			if id != "nickname" {
				m.FaceURL = "own"
			}
		}
		e.addGroup("foreign", map[string]int32{"owner": constant.GroupOwner})
		return e
	}
	req := &pbgroup.NotificationUserInfoUpdateReq{UserID: "member1", NewUserInfo: &sdkws.UserInfo{UserID: "member1", Nickname: "new"}}

	t.Run("affected groups", func(t *testing.T) {
		e := setup(t)
		_, err := e.s.NotificationUserInfoUpdate(asUser("member1"), req)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"g1/member1", "nickname/member1", "face/member1"}, e.db.incrVersions)
		require.ElementsMatch(t, []string{envGroup, "nickname", "face"}, e.db.hashDeleted)
		sent := e.notices()
		require.ElementsMatch(t, []string{envGroup, "nickname", "face"}, noticeReceivers(sent, constant.GroupMemberInfoSetNotification))
		require.Len(t, sent, 3)
		for _, n := range sent {
			var tips sdkws.GroupMemberInfoSetTips
			n.decode(t, &tips)
			require.Equal(t, n.RecvID, tips.Group.GroupID)
			require.Equal(t, "owner", tips.Group.OwnerUserID)
			require.Equal(t, "member1", tips.ChangedUser.UserID)
			require.Equal(t, "member1", tips.OpUser.UserID)
		}
	})
	t.Run("user is in no group", func(t *testing.T) {
		e := setup(t)
		_, err := e.s.NotificationUserInfoUpdate(asUser("stranger1"), &pbgroup.NotificationUserInfoUpdateReq{UserID: "stranger1", NewUserInfo: &sdkws.UserInfo{UserID: "stranger1"}})
		require.NoError(t, err)
		require.Empty(t, e.db.incrVersions)
		require.Empty(t, e.notices())
	})
	for _, dependency := range []string{"FindGroupMemberUser", "MemberGroupIncrVersion", "DeleteGroupMemberHash"} {
		t.Run(dependency+" fails", func(t *testing.T) {
			e := setup(t)
			e.db.fail[dependency] = errEnvDown
			_, err := e.s.NotificationUserInfoUpdate(asUser("member1"), req)
			require.ErrorIs(t, err, errEnvDown)
		})
	}
}
