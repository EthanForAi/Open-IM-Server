package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/db/pagination"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
)

type friendCache struct {
	cache.FriendCache
	ctrlLog
	ids map[string][]string
	err error
}

func (c *friendCache) CloneFriendCache() cache.FriendCache { return c }
func (c *friendCache) ChainExecDel(ctx context.Context) error {
	return c.ctrlLog.ChainExecDel(ctx)
}
func (c *friendCache) DelFriendIDs(ids ...string) cache.FriendCache {
	c.add("DelFriendIDs", ids...)
	return c
}
func (c *friendCache) DelMaxFriendVersion(ids ...string) cache.FriendCache {
	c.add("DelVersion", ids...)
	return c
}
func (c *friendCache) DelFriend(owner, friend string) cache.FriendCache {
	c.add("DelFriend", owner, friend)
	return c
}
func (c *friendCache) DelFriends(owner string, friends []string) cache.FriendCache {
	c.add("DelFriends "+owner, friends...)
	return c
}
func (c *friendCache) DelOwner(friend string, owners []string) cache.FriendCache {
	c.add("DelOwner "+friend, owners...)
	return c
}
func (c *friendCache) GetFriendIDs(_ context.Context, userID string) ([]string, error) {
	return c.ids[userID], c.err
}
func (c *friendCache) FindMaxFriendVersion(_ context.Context, userID string) (*model.VersionLog, error) {
	return &model.VersionLog{DID: userID, Version: 8}, c.err
}

// friendDB holds friendships as owner->friend pairs.
type friendDB struct {
	database.Friend
	ctrlCalls
	pairs [][2]string
}

func (d *friendDB) has(owner, friend string) bool {
	for _, p := range d.pairs {
		if p == [2]string{owner, friend} {
			return true
		}
	}
	return false
}
func (d *friendDB) FindFriends(_ context.Context, owner string, ids []string) (res []*model.Friend, err error) {
	if d.failAt == "FindFriends" {
		return nil, errCtrl
	}
	for _, id := range ids {
		if d.has(owner, id) {
			res = append(res, &model.Friend{OwnerUserID: owner, FriendUserID: id})
		}
	}
	return res, nil
}
func (d *friendDB) FindReversalFriends(_ context.Context, friend string, owners []string) (res []*model.Friend, err error) {
	if d.failAt == "FindReversalFriends" {
		return nil, errCtrl
	}
	for _, id := range owners {
		if d.has(id, friend) {
			res = append(res, &model.Friend{OwnerUserID: id, FriendUserID: friend})
		}
	}
	return res, nil
}
func (d *friendDB) FindUserState(_ context.Context, a, b string) (res []*model.Friend, err error) {
	if d.failAt == "FindUserState" {
		return nil, errCtrl
	}
	for _, p := range [][2]string{{a, b}, {b, a}} {
		if d.has(p[0], p[1]) {
			res = append(res, &model.Friend{OwnerUserID: p[0], FriendUserID: p[1]})
		}
	}
	return res, nil
}
func (d *friendDB) Create(_ context.Context, friends []*model.Friend) error {
	for _, f := range friends {
		if err := d.write("Create", f.OwnerUserID, f.FriendUserID, f.AddSource, f.OperatorUserID); err != nil {
			return err
		}
	}
	return nil
}
func (d *friendDB) Delete(_ context.Context, owner string, ids []string) error {
	return d.write("Delete", owner, ids)
}
func (d *friendDB) UpdateRemark(_ context.Context, owner, friend, remark string) error {
	return d.write("UpdateRemark", owner, friend, "["+remark+"]")
}
func (d *friendDB) UpdateFriends(_ context.Context, owner string, ids []string, val map[string]any) error {
	return d.write("UpdateFriends", owner, ids, val)
}
func (d *friendDB) IncrVersion(_ context.Context, owner string, ids []string, state int32) error {
	return d.write("IncrVersion", owner, ids, state)
}
func (d *friendDB) FindIncrVersion(_ context.Context, owner string, version uint, limit int) (*model.VersionLog, error) {
	return &model.VersionLog{DID: owner, Version: version, LogLen: limit}, nil
}
func (d *friendDB) FindFriendUserID(_ context.Context, friend string) ([]string, error) {
	return []string{"owner-of-" + friend}, nil
}
func (d *friendDB) FindOwnerFriends(context.Context, string, pagination.Pagination) (int64, []*model.Friend, error) {
	return 3, nil, nil
}
func (d *friendDB) FindInWhoseFriends(context.Context, string, pagination.Pagination) (int64, []*model.Friend, error) {
	return 4, nil, nil
}

type friendRequestDB struct {
	database.FriendRequest
	ctrlCalls
	reqs    map[[2]string]*model.FriendRequest
	takeErr error
	created []*model.FriendRequest
	updates []map[string]any
	saved   []*model.FriendRequest
}

func (d *friendRequestDB) Take(_ context.Context, from, to string) (*model.FriendRequest, error) {
	if d.takeErr != nil {
		return nil, d.takeErr
	}
	if r, ok := d.reqs[[2]string{from, to}]; ok {
		return r, nil
	}
	return nil, errs.Wrap(mongo.ErrNoDocuments)
}
func (d *friendRequestDB) Create(_ context.Context, reqs []*model.FriendRequest) error {
	d.created = append(d.created, reqs...)
	return d.write("Create")
}
func (d *friendRequestDB) UpdateByMap(_ context.Context, from, to string, m map[string]any) error {
	d.updates = append(d.updates, m)
	return d.write("UpdateByMap", from, to)
}
func (d *friendRequestDB) Update(_ context.Context, r *model.FriendRequest) error {
	d.saved = append(d.saved, r)
	return d.write("Update", r.FromUserID, r.ToUserID, r.HandleResult)
}
func (d *friendRequestDB) GetUnhandledCount(_ context.Context, _ string, ts int64) (int64, error) {
	return ts, nil
}
func (d *friendRequestDB) FindBothFriendRequests(_ context.Context, from, to string) ([]*model.FriendRequest, error) {
	return []*model.FriendRequest{{FromUserID: from, ToUserID: to}}, nil
}
func (d *friendRequestDB) FindFromUserID(_ context.Context, _ string, results []int, _ pagination.Pagination) (int64, []*model.FriendRequest, error) {
	return int64(len(results)), nil, nil
}
func (d *friendRequestDB) FindToUserID(_ context.Context, _ string, results []int, _ pagination.Pagination) (int64, []*model.FriendRequest, error) {
	return int64(len(results)) + 10, nil, nil
}

type friendFixture struct {
	db    FriendDatabase
	f     *friendDB
	r     *friendRequestDB
	cache *friendCache
	tx    *ctrlTx
}

func newFriendFixture(pairs ...[2]string) *friendFixture {
	x := &friendFixture{f: &friendDB{pairs: pairs}, r: &friendRequestDB{reqs: map[[2]string]*model.FriendRequest{}}, cache: &friendCache{ids: map[string][]string{}}, tx: &ctrlTx{}}
	x.db = NewFriendDatabase(x.f, x.r, x.cache, x.tx)
	return x
}

func TestFriend_CheckIn(t *testing.T) {
	x := newFriendFixture()
	x.cache.ids["alice"] = []string{"bob"}
	in1, in2, err := x.db.CheckIn(ctx0, "alice", "bob")
	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, []bool{in1, in2}, "friendship can be one-sided")
	in1, in2, _ = x.db.CheckIn(ctx0, "bob", "alice")
	require.Equal(t, []bool{false, true}, []bool{in1, in2})
	x.cache.err = errCtrl
	_, _, err = x.db.CheckIn(ctx0, "alice", "bob")
	require.ErrorIs(t, err, errCtrl)
}

func TestFriend_AddFriendRequest(t *testing.T) {
	t.Run("first request is created", func(t *testing.T) {
		x := newFriendFixture()
		require.NoError(t, x.db.AddFriendRequest(ctx0, "alice", "bob", "hi", "ex"))
		require.Len(t, x.r.created, 1)
		r := x.r.created[0]
		require.Equal(t, []string{"alice", "bob", "hi", "ex"}, []string{r.FromUserID, r.ToUserID, r.ReqMsg, r.Ex})
		require.Zero(t, r.HandleResult)
		require.WithinDuration(t, time.Now(), r.CreateTime, time.Minute)
	})
	t.Run("a refused request can be sent again", func(t *testing.T) {
		x := newFriendFixture()
		x.r.reqs[[2]string{"alice", "bob"}] = &model.FriendRequest{HandleResult: constant.FriendResponseRefuse}
		require.NoError(t, x.db.AddFriendRequest(ctx0, "alice", "bob", "again", ""))
		require.Empty(t, x.r.created)
		m := x.r.updates[0]
		require.Equal(t, []any{0, "", "again", ""}, []any{m["handle_result"], m["handle_msg"], m["req_msg"], m["ex"]})
		require.Contains(t, m, "create_time")
	})
	t.Run("database failure", func(t *testing.T) {
		x := newFriendFixture()
		x.r.takeErr = errCtrl
		require.ErrorIs(t, x.db.AddFriendRequest(ctx0, "alice", "bob", "", ""), errCtrl)
		require.Empty(t, x.r.writes)
		require.Equal(t, 1, x.tx.rolledBack)
	})
}

func TestFriend_BecomeFriends(t *testing.T) {
	ctx := mcontext.WithOpUserIDContext(ctx0, "op")
	t.Run("adds both directions, once per user", func(t *testing.T) {
		x := newFriendFixture()
		require.NoError(t, x.db.BecomeFriends(ctx, "alice", []string{"bob", "alice", "bob"}, 2))
		require.Equal(t, []string{"Create alice bob 2 op", "Create bob alice 2 op"}, x.f.writes)
		require.Subset(t, x.cache.deleted, []string{"DelFriendIDs alice", "DelVersion alice", "DelFriendIDs bob", "DelVersion bob", "DelFriends alice bob", "DelOwner alice bob"})
	})
	t.Run("adds only the missing direction", func(t *testing.T) {
		x := newFriendFixture([2]string{"alice", "bob"}, [2]string{"carol", "alice"})
		require.NoError(t, x.db.BecomeFriends(ctx, "alice", []string{"bob", "carol"}, 1))
		require.Equal(t, []string{"Create bob alice 1 op", "Create alice carol 1 op"}, x.f.writes)
		require.Contains(t, x.cache.deleted, "DelFriendIDs bob")
		require.Contains(t, x.cache.deleted, "DelVersion carol")
	})
	t.Run("nothing to do", func(t *testing.T) {
		x := newFriendFixture([2]string{"alice", "bob"}, [2]string{"bob", "alice"})
		require.NoError(t, x.db.BecomeFriends(ctx, "alice", []string{"bob", "alice"}, 1))
		require.NoError(t, x.db.BecomeFriends(ctx, "alice", nil, 1))
		require.Empty(t, x.f.writes)
		require.Empty(t, x.cache.deleted)
	})
	for _, failAt := range []string{"FindFriends", "FindReversalFriends", "Create"} {
		t.Run("failure in "+failAt, func(t *testing.T) {
			x := newFriendFixture()
			x.f.failAt = failAt
			require.ErrorIs(t, x.db.BecomeFriends(ctx, "alice", []string{"bob"}, 1), errCtrl)
			require.Equal(t, 1, x.tx.rolledBack)
			require.Empty(t, x.cache.deleted)
		})
	}
}

func TestFriend_RefuseFriendRequest(t *testing.T) {
	x := newFriendFixture()
	arg := &model.FriendRequest{FromUserID: "alice", ToUserID: "bob", HandleMsg: "no"}
	require.Error(t, x.db.RefuseFriendRequest(ctx0, arg), "there is no request")

	x.r.reqs[[2]string{"alice", "bob"}] = &model.FriendRequest{}
	require.NoError(t, x.db.RefuseFriendRequest(ctx0, arg))
	require.EqualValues(t, constant.FriendResponseRefuse, x.r.saved[0].HandleResult)
	require.WithinDuration(t, time.Now(), x.r.saved[0].HandleTime, time.Minute)
	require.Empty(t, x.f.writes)

	for _, handled := range []int32{constant.FriendResponseAgree, constant.FriendResponseRefuse} {
		x.r.reqs[[2]string{"alice", "bob"}] = &model.FriendRequest{HandleResult: handled}
		require.True(t, servererrs.ErrFriendRequestHandled.Is(x.db.RefuseFriendRequest(ctx0, arg)))
	}
	require.Len(t, x.r.saved, 1)

	x.r.reqs[[2]string{"alice", "bob"}] = &model.FriendRequest{}
	x.r.failAt = "Update"
	require.ErrorIs(t, x.db.RefuseFriendRequest(ctx0, arg), errCtrl)
}

func TestFriend_AgreeFriendRequest(t *testing.T) {
	ctx := mcontext.WithOpUserIDContext(ctx0, "bob")
	arg := func() *model.FriendRequest { return &model.FriendRequest{FromUserID: "alice", ToUserID: "bob"} }
	open := func(x *friendFixture) {
		x.r.reqs[[2]string{"alice", "bob"}] = &model.FriendRequest{FromUserID: "alice", ToUserID: "bob"}
	}
	t.Run("creates the friendship in both directions", func(t *testing.T) {
		x := newFriendFixture()
		open(x)
		require.NoError(t, x.db.AgreeFriendRequest(ctx, arg()))
		require.Equal(t, []string{"Update alice bob 1"}, x.r.writes)
		require.Equal(t, "bob", x.r.saved[0].HandlerUserID)
		require.Equal(t, []string{"Create bob alice 2 alice", "Create alice bob 2 alice"}, x.f.writes)
		require.Equal(t, []string{"DelFriendIDs bob alice", "DelVersion bob alice"}, x.cache.deleted)
	})
	t.Run("an open request in the other direction is agreed too", func(t *testing.T) {
		x := newFriendFixture([2]string{"alice", "bob"})
		open(x)
		x.r.reqs[[2]string{"bob", "alice"}] = &model.FriendRequest{FromUserID: "bob", ToUserID: "alice"}
		require.NoError(t, x.db.AgreeFriendRequest(ctx, arg()))
		require.Equal(t, []string{"Update alice bob 1", "Update bob alice 1"}, x.r.writes)
		require.Equal(t, []string{"Create bob alice 2 alice"}, x.f.writes, "the existing direction stays")
	})
	t.Run("a refused request in the other direction stays refused", func(t *testing.T) {
		x := newFriendFixture([2]string{"alice", "bob"}, [2]string{"bob", "alice"})
		open(x)
		x.r.reqs[[2]string{"bob", "alice"}] = &model.FriendRequest{FromUserID: "bob", ToUserID: "alice", HandleResult: constant.FriendResponseRefuse}
		require.NoError(t, x.db.AgreeFriendRequest(ctx, arg()))
		require.Equal(t, []string{"Update alice bob 1"}, x.r.writes)
		require.Empty(t, x.f.writes)
	})
	t.Run("missing or handled requests change nothing", func(t *testing.T) {
		x := newFriendFixture()
		require.Error(t, x.db.AgreeFriendRequest(ctx, arg()))
		x.r.reqs[[2]string{"alice", "bob"}] = &model.FriendRequest{HandleResult: constant.FriendResponseRefuse}
		require.True(t, errs.ErrArgs.Is(x.db.AgreeFriendRequest(ctx, arg())))
		require.Empty(t, x.r.writes)
		require.Empty(t, x.f.writes)
		require.Empty(t, x.cache.deleted)
	})
	for name, breakIt := range map[string]func(*friendFixture){
		"request update":  func(x *friendFixture) { x.r.failAt = "Update" },
		"friend state":    func(x *friendFixture) { x.f.failAt = "FindUserState" },
		"friend creation": func(x *friendFixture) { x.f.failAt = "Create" },
		"cache deletion":  func(x *friendFixture) { x.cache.execErr = errCtrl },
	} {
		t.Run("failure in "+name, func(t *testing.T) {
			x := newFriendFixture()
			open(x)
			breakIt(x)
			require.ErrorIs(t, x.db.AgreeFriendRequest(ctx, arg()), errCtrl)
			require.Equal(t, 1, x.tx.rolledBack)
			require.Empty(t, x.cache.deleted)
		})
	}
}

func TestFriend_ChangesDropTheRightCaches(t *testing.T) {
	for name, tt := range map[string]struct {
		call    func(FriendDatabase) error
		write   string
		deleted []string
	}{
		"Delete": {func(f FriendDatabase) error { return f.Delete(ctx0, "alice", []string{"bob"}) },
			"Delete alice [bob]", []string{"DelFriendIDs bob alice", "DelVersion bob alice"}},
		"UpdateRemark": {func(f FriendDatabase) error { return f.UpdateRemark(ctx0, "alice", "bob", "") },
			"UpdateRemark alice bob []", []string{"DelFriend alice bob", "DelVersion alice"}},
		"UpdateFriends": {func(f FriendDatabase) error {
			return f.UpdateFriends(ctx0, "alice", []string{"bob", "carol"}, map[string]any{"is_pinned": true})
		}, "UpdateFriends alice [bob carol] map[is_pinned:true]", []string{"DelFriends alice bob carol", "DelVersion alice", "DelFriendIDs alice"}},
		"IncrVersion": {func(f FriendDatabase) error { return f.OwnerIncrVersion(ctx0, "alice", []string{"bob"}, 2) },
			"IncrVersion alice [bob] 2", []string{"DelVersion alice"}},
	} {
		t.Run(name, func(t *testing.T) {
			x := newFriendFixture()
			require.NoError(t, tt.call(x.db))
			require.Equal(t, []string{tt.write}, x.f.writes)
			require.Equal(t, tt.deleted, x.cache.deleted)

			x = newFriendFixture()
			x.f.failAt = name
			require.ErrorIs(t, tt.call(x.db), errCtrl)
			require.Empty(t, x.cache.deleted)
		})
	}
	x := newFriendFixture()
	require.NoError(t, x.db.UpdateFriends(ctx0, "alice", []string{"bob"}, nil))
	require.Empty(t, x.f.writes, "no fields, no write")
}

func TestFriend_Queries(t *testing.T) {
	x := newFriendFixture([2]string{"alice", "bob"})
	x.cache.ids["alice"] = []string{"bob"}
	friends, err := x.db.FindFriendsWithError(ctx0, "alice", []string{"bob", "nobody"})
	require.NoError(t, err)
	require.Len(t, friends, 1)
	x.f.failAt = "FindFriends"
	_, err = x.db.FindFriendsWithError(ctx0, "alice", []string{"bob"})
	require.ErrorIs(t, err, errCtrl)
	ids, _ := x.db.FindFriendUserIDs(ctx0, "alice")
	require.Equal(t, []string{"bob"}, ids)
	owners, _ := x.db.FindFriendUserID(ctx0, "bob")
	require.Equal(t, []string{"owner-of-bob"}, owners)
	n, _, _ := x.db.PageOwnerFriends(ctx0, "alice", ctrlPage{1, 1})
	require.EqualValues(t, 3, n)
	n, _, _ = x.db.PageInWhoseFriends(ctx0, "alice", ctrlPage{1, 1})
	require.EqualValues(t, 4, n)
	n, _, _ = x.db.PageFriendRequestFromMe(ctx0, "alice", []int{0, 1}, ctrlPage{1, 1})
	require.EqualValues(t, 2, n)
	n, _, _ = x.db.PageFriendRequestToMe(ctx0, "alice", []int{0, 1}, ctrlPage{1, 1})
	require.EqualValues(t, 12, n)
	both, _ := x.db.FindBothFriendRequests(ctx0, "alice", "bob")
	require.Equal(t, "bob", both[0].ToUserID)
	n, _ = x.db.GetUnhandledCount(ctx0, "bob", 77)
	require.EqualValues(t, 77, n)
	v, _ := x.db.FindFriendIncrVersion(ctx0, "alice", 5, 6)
	require.Equal(t, &model.VersionLog{DID: "alice", Version: 5, LogLen: 6}, v)
	v, _ = x.db.FindMaxFriendVersionCache(ctx0, "alice")
	require.EqualValues(t, 8, v.Version)
}
