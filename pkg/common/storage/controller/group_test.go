package controller

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/common"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/db/pagination"
)

type groupCache struct {
	cache.GroupCache
	ctrlLog
	members map[string][]string // group -> users
	joined  map[string][]string // user -> groups
	err     error
}

func (c *groupCache) CloneGroupCache() cache.GroupCache      { return c }
func (c *groupCache) ChainExecDel(ctx context.Context) error { return c.ctrlLog.ChainExecDel(ctx) }
func (c *groupCache) del(name string, args ...string) cache.GroupCache {
	c.add(name, args...)
	return c
}
func (c *groupCache) DelGroupsInfo(ids ...string) cache.GroupCache   { return c.del("info", ids...) }
func (c *groupCache) DelGroupMembersHash(id string) cache.GroupCache { return c.del("hash", id) }
func (c *groupCache) DelGroupMemberIDs(id string) cache.GroupCache   { return c.del("memberIDs", id) }
func (c *groupCache) DelJoinedGroupID(ids ...string) cache.GroupCache {
	return c.del("joined", ids...)
}
func (c *groupCache) DelGroupRoleLevel(id string, levels []int32) cache.GroupCache {
	return c.del("role", id, strconv.Itoa(int(levels[0])))
}
func (c *groupCache) DelGroupAllRoleLevel(id string) cache.GroupCache { return c.del("allRoles", id) }
func (c *groupCache) DelGroupMembersInfo(id string, users ...string) cache.GroupCache {
	return c.del("memberInfo "+id, users...)
}
func (c *groupCache) DelGroupsMemberNum(ids ...string) cache.GroupCache { return c.del("num", ids...) }
func (c *groupCache) DelMaxGroupMemberVersion(ids ...string) cache.GroupCache {
	return c.del("memberVersion", ids...)
}
func (c *groupCache) DelMaxJoinGroupVersion(ids ...string) cache.GroupCache {
	return c.del("joinVersion", ids...)
}
func (c *groupCache) GetGroupMemberIDs(_ context.Context, id string) ([]string, error) {
	return c.members[id], c.err
}
func (c *groupCache) GetJoinedGroupIDs(_ context.Context, id string) ([]string, error) {
	return c.joined[id], c.err
}
func (c *groupCache) GetGroupMembersInfo(_ context.Context, id string, users []string) ([]*model.GroupMember, error) {
	var res []*model.GroupMember
	for _, u := range users {
		res = append(res, &model.GroupMember{GroupID: id, UserID: u})
	}
	return res, c.err
}
func (c *groupCache) GetGroupMemberNum(_ context.Context, id string) (int64, error) {
	return int64(len(c.members[id])), c.err
}
func (c *groupCache) GetGroupMemberNums(_ context.Context, ids []string) (map[string]int64, error) {
	res := map[string]int64{}
	for _, id := range ids {
		res[id] = int64(len(c.members[id]))
	}
	return res, c.err
}
func (c *groupCache) BatchFindMaxGroupMemberVersion(_ context.Context, ids []string) ([]*model.VersionLog, error) {
	var res []*model.VersionLog
	for i, id := range ids {
		res = append(res, &model.VersionLog{DID: id, Version: uint(i + 1)})
	}
	return res, c.err
}

type groupDB struct {
	database.Group
	*ctrlCalls
}

func (d *groupDB) Create(_ context.Context, groups []*model.Group) error {
	return d.write("CreateGroup", len(groups))
}
func (d *groupDB) UpdateMap(_ context.Context, id string, args map[string]any) error {
	return d.write("UpdateGroup", id, args)
}
func (d *groupDB) UpdateStatus(_ context.Context, id string, status int32) error {
	return d.write("Status", id, status)
}
func (d *groupDB) SearchJoin(_ context.Context, ids []string, keyword string, _ pagination.Pagination) (int64, []*model.Group, error) {
	return int64(len(ids)), []*model.Group{{GroupName: keyword}}, nil
}

type groupMemberDB struct {
	database.GroupMember
	*ctrlCalls
}

func (d *groupMemberDB) Create(_ context.Context, members []*model.GroupMember) error {
	for _, m := range members {
		if err := d.write("CreateMember", m.GroupID, m.UserID); err != nil {
			return err
		}
	}
	return nil
}
func (d *groupMemberDB) Delete(_ context.Context, id string, users []string) error {
	return d.write("DeleteMember", id, users)
}
func (d *groupMemberDB) Update(_ context.Context, id, user string, data map[string]any) error {
	return d.write("UpdateMember", id, user, data)
}
func (d *groupMemberDB) UpdateUserRoleLevels(_ context.Context, id, u1 string, r1 int32, u2 string, r2 int32) error {
	return d.write("Roles", id, u1, r1, u2, r2)
}
func (d *groupMemberDB) MemberGroupIncrVersion(_ context.Context, id string, users []string, state int32) error {
	return d.write("MemberVersion", id, len(users), state)
}
func (d *groupMemberDB) JoinGroupIncrVersion(_ context.Context, user string, ids []string, state int32) error {
	return d.write("JoinVersion", user, ids, state)
}
func (d *groupMemberDB) IsUpdateRoleLevel(data map[string]any) bool {
	_, ok := data["role_level"]
	return ok
}
func (d *groupMemberDB) BatchFindMemberIncrVersion(_ context.Context, ids []string, versions []uint, limits []int) ([]*model.VersionLog, error) {
	if d.failAt == "BatchFind" {
		return nil, errCtrl
	}
	var res []*model.VersionLog
	for i, id := range ids {
		res = append(res, &model.VersionLog{DID: id, Version: versions[i], LogLen: limits[i]})
	}
	return res, nil
}

type groupRequestDB struct {
	database.GroupRequest
	*ctrlCalls
}

func (d *groupRequestDB) Create(_ context.Context, reqs []*model.GroupRequest) error {
	return d.write("CreateRequest", len(reqs))
}
func (d *groupRequestDB) Delete(_ context.Context, id, user string) error {
	return d.write("DeleteRequest", id, user)
}
func (d *groupRequestDB) UpdateHandler(_ context.Context, id, user, msg string, result int32) error {
	return d.write("Handle", id, user, msg, result)
}

type groupFixture struct {
	db    GroupDatabase
	calls *ctrlCalls
	cache *groupCache
	tx    *ctrlTx
}

func newGroupFixture(failAt string) *groupFixture {
	x := &groupFixture{calls: &ctrlCalls{failAt: failAt}, tx: &ctrlTx{}, cache: &groupCache{
		members: map[string][]string{"g1": {"alice", "bob", "carol"}}, joined: map[string][]string{"alice": {"g1", "g2", "g3"}},
	}}
	if failAt == "cache" {
		x.cache.execErr = errCtrl
	}
	x.db = &groupDatabase{groupDB: &groupDB{ctrlCalls: x.calls}, groupMemberDB: &groupMemberDB{ctrlCalls: x.calls}, groupRequestDB: &groupRequestDB{ctrlCalls: x.calls}, ctxTx: x.tx, cache: x.cache}
	return x
}

// groupVersionUpdate records that all members have to fetch the group again.
var groupVersionUpdate = fmt.Sprintf("MemberVersion g1 1 %d", model.VersionStateUpdate)

// groupLeft records that the group disappears from the user's list.
func groupLeft(userID string) string {
	return fmt.Sprintf("JoinVersion %s [g1] %d", userID, model.VersionStateDelete)
}

// Every change must drop exactly the caches it makes stale, and must not commit when a step fails.
func TestGroup_WritesDropTheRightCaches(t *testing.T) {
	member := &model.GroupMember{GroupID: "g1", UserID: "dave", RoleLevel: constant.GroupOrdinaryUsers}
	tests := []struct {
		name    string
		call    func(GroupDatabase) error
		writes  []string
		deleted []string
		failAt  []string
	}{
		{
			name: "create group with members",
			call: func(g GroupDatabase) error {
				return g.CreateGroup(ctx0, []*model.Group{{GroupID: "g1"}}, []*model.GroupMember{member})
			},
			writes:  []string{"CreateGroup 1", "CreateMember g1 dave"},
			deleted: []string{"info g1", "hash g1", "num g1", "memberIDs g1", "allRoles g1", "memberVersion g1", "joined dave", "memberInfo g1 dave", "joinVersion dave"},
			failAt:  []string{"CreateGroup", "CreateMember"},
		},
		{
			name:    "add members only",
			call:    func(g GroupDatabase) error { return g.CreateGroup(ctx0, nil, []*model.GroupMember{member}) },
			writes:  []string{"CreateMember g1 dave"},
			deleted: []string{"hash g1", "num g1", "memberIDs g1", "allRoles g1", "memberVersion g1", "joined dave", "memberInfo g1 dave", "joinVersion dave"},
			failAt:  []string{"CreateMember"},
		},
		{
			name:    "update group",
			call:    func(g GroupDatabase) error { return g.UpdateGroup(ctx0, "g1", map[string]any{"ex": "x"}) },
			writes:  []string{"UpdateGroup g1 map[ex:x]", groupVersionUpdate},
			deleted: []string{"info g1", "memberVersion g1"},
			failAt:  []string{"UpdateGroup", "MemberVersion"},
		},
		{
			name:    "dismiss and keep members",
			call:    func(g GroupDatabase) error { return g.DismissGroup(ctx0, "g1", false) },
			writes:  []string{"Status g1 2", groupVersionUpdate},
			deleted: []string{"info g1", "memberVersion g1"},
			failAt:  []string{"Status", "MemberVersion"},
		},
		{
			name:    "dismiss and remove members",
			call:    func(g GroupDatabase) error { return g.DismissGroup(ctx0, "g1", true) },
			writes:  []string{"Status g1 2", "DeleteMember g1 []", groupLeft("alice"), groupLeft("bob"), groupLeft("carol")},
			deleted: []string{"joined alice bob carol", "memberIDs g1", "num g1", "hash g1", "allRoles g1", "memberInfo g1 alice bob carol", "memberVersion g1", "joinVersion alice bob carol", "info g1"},
			failAt:  []string{"Status", "DeleteMember", "JoinVersion"},
		},
		{
			name:    "accept a join request",
			call:    func(g GroupDatabase) error { return g.HandlerGroupRequest(ctx0, "g1", "dave", "ok", 1, member) },
			writes:  []string{"Handle g1 dave ok 1", "CreateMember g1 dave"},
			deleted: []string{"hash g1", "memberInfo g1 dave", "memberIDs g1", "num g1", "joined dave", "role g1 20", "joinVersion dave", "memberVersion g1"},
			failAt:  []string{"Handle", "CreateMember"},
		},
		{
			name:    "remove members",
			call:    func(g GroupDatabase) error { return g.DeleteGroupMember(ctx0, "g1", []string{"bob", "carol"}) },
			writes:  []string{"DeleteMember g1 [bob carol]"},
			deleted: []string{"hash g1", "memberIDs g1", "num g1", "joined bob carol", "memberInfo g1 bob carol", "allRoles g1", "memberVersion g1", "joinVersion bob carol"},
			failAt:  []string{"DeleteMember"},
		},
		{
			name:    "transfer owner",
			call:    func(g GroupDatabase) error { return g.TransferGroupOwner(ctx0, "g1", "alice", "bob", 20) },
			writes:  []string{"Roles g1 alice 20 bob 100"},
			deleted: []string{"memberInfo g1 alice bob", "allRoles g1", "hash g1", "memberVersion g1", "memberIDs g1"},
			failAt:  []string{"Roles"},
		},
		{
			name: "update several members",
			call: func(g GroupDatabase) error {
				return g.UpdateGroupMembers(ctx0, []*common.BatchUpdateGroupMember{
					{GroupID: "g1", UserID: "bob", Map: map[string]any{"role_level": 60}}, {GroupID: "g2", UserID: "carol", Map: map[string]any{"nickname": "C"}},
				})
			},
			writes:  []string{"UpdateMember g1 bob map[role_level:60]", "UpdateMember g2 carol map[nickname:C]"},
			deleted: []string{"allRoles g1", "memberIDs g1", "memberInfo g1 bob", "memberVersion g1", "hash g1", "memberInfo g2 carol", "memberVersion g2", "hash g2"},
			failAt:  []string{"UpdateMember"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			x := newGroupFixture("")
			require.NoError(t, tt.call(x.db))
			require.Equal(t, tt.writes, x.calls.writes)
			deleted := map[string]struct{}{}
			for _, d := range x.cache.deleted {
				deleted[d] = struct{}{}
			}
			want := map[string]struct{}{}
			for _, d := range tt.deleted {
				want[d] = struct{}{}
			}
			require.Equal(t, want, deleted)
			require.Equal(t, 1, x.tx.committed)

			for _, failAt := range append(tt.failAt, "cache") {
				x = newGroupFixture(failAt)
				require.ErrorIs(t, tt.call(x.db), errCtrl, failAt)
				require.Equal(t, 1, x.tx.rolledBack, failAt)
				require.Empty(t, x.cache.deleted, failAt)
			}
		})
	}
}

func TestGroup_NothingToWrite(t *testing.T) {
	x := newGroupFixture("")
	require.NoError(t, x.db.CreateGroup(ctx0, nil, nil))
	require.NoError(t, x.db.UpdateGroupMember(ctx0, "g1", "bob", nil))
	require.NoError(t, x.db.UpdateGroupMembers(ctx0, nil))
	require.NoError(t, x.db.DeleteGroupMemberHash(ctx0, nil))
	require.Empty(t, x.calls.writes)
	require.Empty(t, x.cache.deleted)
}

func TestGroup_RefusedJoinRequestAddsNobody(t *testing.T) {
	x := newGroupFixture("")
	require.NoError(t, x.db.HandlerGroupRequest(ctx0, "g1", "dave", "no", -1, nil))
	require.Equal(t, []string{"Handle g1 dave no -1"}, x.calls.writes)
	require.Empty(t, x.cache.deleted)
}

func TestGroup_UpdateGroupMember(t *testing.T) {
	x := newGroupFixture("")
	require.NoError(t, x.db.UpdateGroupMember(ctx0, "g1", "bob", map[string]any{"mute_end_time": 1}))
	require.Subset(t, x.cache.deleted, []string{"memberInfo g1 bob", "memberVersion g1"})
	require.NotContains(t, x.cache.deleted, "allRoles g1")
	x = newGroupFixture("")
	require.NoError(t, x.db.UpdateGroupMember(ctx0, "g1", "bob", map[string]any{"role_level": 60}))
	require.Subset(t, x.cache.deleted, []string{"allRoles g1", "memberIDs g1"})
	x = newGroupFixture("UpdateMember")
	require.ErrorIs(t, x.db.UpdateGroupMember(ctx0, "g1", "bob", map[string]any{"ex": 1}), errCtrl)
	require.Empty(t, x.cache.deleted)
}

func TestGroup_DismissNeedsTheMemberList(t *testing.T) {
	x := newGroupFixture("")
	x.cache.err = errCtrl
	require.ErrorIs(t, x.db.DismissGroup(ctx0, "g1", true), errCtrl)
	require.Equal(t, 1, x.tx.rolledBack)
	require.NotContains(t, x.calls.writes, "DeleteMember g1 []")
}

func TestGroup_NewRequestReplacesTheOldOne(t *testing.T) {
	reqs := []*model.GroupRequest{{GroupID: "g1", UserID: "dave"}, {GroupID: "g2", UserID: "erin"}}
	x := newGroupFixture("")
	require.NoError(t, x.db.CreateGroupRequest(ctx0, reqs))
	require.Equal(t, []string{"DeleteRequest g1 dave", "DeleteRequest g2 erin", "CreateRequest 2"}, x.calls.writes)
	for _, failAt := range []string{"DeleteRequest", "CreateRequest"} {
		x = newGroupFixture(failAt)
		require.ErrorIs(t, x.db.CreateGroupRequest(ctx0, reqs), errCtrl)
		require.Equal(t, 1, x.tx.rolledBack)
	}
}

func TestGroup_HashAndVersionMaintenance(t *testing.T) {
	x := newGroupFixture("")
	require.NoError(t, x.db.DeleteGroupMemberHash(ctx0, []string{"g1", "g2"}))
	require.NoError(t, x.db.MemberGroupIncrVersion(ctx0, "g1", []string{"bob"}, 2))
	require.Equal(t, []string{"hash g1", "hash g2", "memberVersion g1"}, x.cache.deleted)
	x = newGroupFixture("MemberVersion")
	require.ErrorIs(t, x.db.MemberGroupIncrVersion(ctx0, "g1", []string{"bob"}, 2), errCtrl)
	require.Empty(t, x.cache.deleted)
}

func TestGroup_Paging(t *testing.T) {
	x := newGroupFixture("")
	for _, tt := range []struct {
		page ctrlPage
		want []string
	}{{ctrlPage{1, 2}, []string{"alice", "bob"}}, {ctrlPage{2, 2}, []string{"carol"}}, {ctrlPage{3, 2}, nil}, {ctrlPage{1, 3}, []string{"alice", "bob", "carol"}}} {
		total, members, err := x.db.PageGetGroupMember(ctx0, "g1", tt.page)
		require.NoError(t, err)
		require.EqualValues(t, 3, total)
		var got []string
		for _, m := range members {
			got = append(got, m.UserID)
		}
		require.Equal(t, tt.want, got)
	}
	total, joined, err := x.db.PageGetJoinGroup(ctx0, "alice", ctrlPage{2, 2})
	require.NoError(t, err)
	require.EqualValues(t, 3, total)
	require.Equal(t, []*model.GroupMember{{GroupID: "g3", UserID: "alice"}}, joined)
	total, joined, err = x.db.PageGetJoinGroup(ctx0, "nobody", ctrlPage{1, 2})
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, joined)

	x.cache.err = errCtrl
	_, _, err = x.db.PageGetGroupMember(ctx0, "g1", ctrlPage{1, 2})
	require.ErrorIs(t, err, errCtrl)
	_, _, err = x.db.PageGetJoinGroup(ctx0, "alice", ctrlPage{1, 2})
	require.ErrorIs(t, err, errCtrl)
	_, _, err = x.db.SearchJoinGroup(ctx0, "alice", "w", ctrlPage{1, 2})
	require.ErrorIs(t, err, errCtrl)
}

func TestGroup_NumbersVersionsAndSearch(t *testing.T) {
	x := newGroupFixture("")
	n, err := x.db.FindGroupMemberNum(ctx0, "g1")
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
	nums, err := x.db.FindGroupMemberNums(ctx0, []string{"g1", "none"})
	require.NoError(t, err)
	require.Equal(t, map[string]uint32{"g1": 3, "none": 0}, nums)
	mapped, err := x.db.MapGroupMemberNum(ctx0, []string{"g1", "none"})
	require.NoError(t, err)
	require.Equal(t, nums, mapped)

	logs, err := x.db.BatchFindMemberIncrVersion(ctx0, []string{"g1", "g2"}, []uint64{4, 5}, []int{6, 7})
	require.NoError(t, err)
	require.Equal(t, &model.VersionLog{DID: "g2", Version: 5, LogLen: 7}, logs["g2"])
	maxLogs, err := x.db.BatchFindMaxGroupMemberVersionCache(ctx0, []string{"g1", "g2"})
	require.NoError(t, err)
	require.EqualValues(t, 2, maxLogs["g2"].Version)
	_, err = x.db.BatchFindMemberIncrVersion(ctx0, nil, nil, nil)
	require.Error(t, err)
	_, err = x.db.BatchFindMaxGroupMemberVersionCache(ctx0, nil)
	require.Error(t, err)

	total, groups, err := x.db.SearchJoinGroup(ctx0, "alice", "word", ctrlPage{1, 2})
	require.NoError(t, err)
	require.EqualValues(t, 3, total, "only joined groups are searched")
	require.Equal(t, "word", groups[0].GroupName)

	x = newGroupFixture("BatchFind")
	x.cache.err = errCtrl
	_, err = x.db.BatchFindMemberIncrVersion(ctx0, []string{"g1"}, []uint64{1}, []int{1})
	require.ErrorIs(t, err, errCtrl)
	_, err = x.db.BatchFindMaxGroupMemberVersionCache(ctx0, []string{"g1"})
	require.ErrorIs(t, err, errCtrl)
	_, err = x.db.FindGroupMemberNum(ctx0, "g1")
	require.ErrorIs(t, err, errCtrl)
	_, err = x.db.FindGroupMemberNums(ctx0, []string{"g1"})
	require.ErrorIs(t, err, errCtrl)
	_, err = x.db.MapGroupMemberNum(ctx0, []string{"g1"})
	require.ErrorIs(t, err, errCtrl)
}

// KNOWN ISSUE, current behavior.
// The member hash covers every field of the members (mute time, role, nickname), so changing one
// member must drop it, as UpdateGroupMembers does. It stays, and get_group_abstract_info returns an
// old hash after a member was muted.
func TestKnownIssue_ChangingOneMemberKeepsTheOldHash(t *testing.T) {
	x := newGroupFixture("")
	require.NoError(t, x.db.UpdateGroupMember(ctx0, "g1", "bob", map[string]any{"mute_end_time": 1}))
	require.NotContains(t, x.cache.deleted, "hash g1")
}
