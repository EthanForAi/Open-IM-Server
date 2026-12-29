package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	pbpush "github.com/openimsdk/protocol/push"
	"github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/db/pagination"
	"github.com/openimsdk/tools/errs"
)

// ---- blacklist ----

type blackCache struct {
	cache.BlackCache
	ctrlLog
	ids map[string][]string
	err error
}

func (c *blackCache) CloneBlackCache() cache.BlackCache { return c }
func (c *blackCache) DelBlackIDs(_ context.Context, userID string) cache.BlackCache {
	c.add("DelBlackIDs", userID)
	return c
}
func (c *blackCache) ChainExecDel(ctx context.Context) error { return c.ctrlLog.ChainExecDel(ctx) }
func (c *blackCache) GetBlackIDs(_ context.Context, userID string) ([]string, error) {
	if c.err != nil {
		return nil, c.err
	}
	return c.ids[userID], nil
}

type blackDB struct {
	database.Black
	ctrlCalls
}

func (d *blackDB) Create(_ context.Context, blacks []*model.Black) error {
	return d.write("Create", len(blacks))
}
func (d *blackDB) Delete(_ context.Context, blacks []*model.Black) error {
	return d.write("Delete", len(blacks))
}
func (d *blackDB) FindOwnerBlackInfos(_ context.Context, owner string, userIDs []string) ([]*model.Black, error) {
	return []*model.Black{{OwnerUserID: owner, BlockUserID: userIDs[0]}}, nil
}
func (d *blackDB) FindOwnerBlacks(_ context.Context, owner string, _ pagination.Pagination) (int64, []*model.Black, error) {
	return 9, []*model.Black{{OwnerUserID: owner}}, nil
}

func TestBlack_ChangesDropTheOwnersCache(t *testing.T) {
	ctx := context.Background()
	blacks := []*model.Black{{OwnerUserID: "alice", BlockUserID: "bob"}, {OwnerUserID: "carol", BlockUserID: "bob"}}
	for name, call := range map[string]func(BlackDatabase) error{
		"Create": func(b BlackDatabase) error { return b.Create(ctx, blacks) },
		"Delete": func(b BlackDatabase) error { return b.Delete(ctx, blacks) },
	} {
		t.Run(name, func(t *testing.T) {
			db, c := &blackDB{}, &blackCache{}
			require.NoError(t, call(NewBlackDatabase(db, c)))
			require.Equal(t, []string{name + " 2"}, db.writes)
			require.Equal(t, []string{"DelBlackIDs alice", "DelBlackIDs carol"}, c.deleted)

			db, c = &blackDB{ctrlCalls: ctrlCalls{failAt: name}}, &blackCache{}
			require.ErrorIs(t, call(NewBlackDatabase(db, c)), errCtrl)
			require.Empty(t, c.deleted)

			c = &blackCache{ctrlLog: ctrlLog{execErr: errCtrl}}
			require.ErrorIs(t, call(NewBlackDatabase(&blackDB{}, c)), errCtrl)
		})
	}
}

func TestBlack_CheckInLooksInBothDirections(t *testing.T) {
	c := &blackCache{ids: map[string][]string{"alice": {"x", "bob"}, "carol": {"alice"}}}
	b := NewBlackDatabase(&blackDB{}, c)
	for _, tt := range []struct {
		user1, user2 string
		in1, in2     bool
	}{{"alice", "bob", true, false}, {"bob", "alice", false, true}, {"alice", "carol", false, true}, {"bob", "carol", false, false}} {
		in1, in2, err := b.CheckIn(context.Background(), tt.user1, tt.user2)
		require.NoError(t, err)
		require.Equal(t, []bool{tt.in1, tt.in2}, []bool{in1, in2}, "%s %s", tt.user1, tt.user2)
	}
	c.err = errCtrl
	_, _, err := b.CheckIn(context.Background(), "alice", "bob")
	require.ErrorIs(t, err, errCtrl)
}

func TestBlack_Queries(t *testing.T) {
	b := NewBlackDatabase(&blackDB{}, &blackCache{ids: map[string][]string{"alice": {"bob"}}})
	infos, err := b.FindBlackInfos(context.Background(), "alice", []string{"bob"})
	require.NoError(t, err)
	require.Equal(t, "bob", infos[0].BlockUserID)
	total, page, err := b.FindOwnerBlacks(context.Background(), "alice", ctrlPage{1, 10})
	require.NoError(t, err)
	require.EqualValues(t, 9, total)
	require.Len(t, page, 1)
	ids, err := b.(*blackDatabase).FindBlackIDs(context.Background(), "alice")
	require.NoError(t, err)
	require.Equal(t, []string{"bob"}, ids)
}

// ---- client config ----

type clientConfigDeps struct {
	database.ClientConfig
	cache.ClientConfigCache
	ctrlCalls
}

func (d *clientConfigDeps) Set(_ context.Context, userID string, config map[string]string) error {
	return d.write("Set", userID, config)
}
func (d *clientConfigDeps) Del(_ context.Context, userID string, keys []string) error {
	return d.write("Del", userID, keys)
}
func (d *clientConfigDeps) DeleteUserCache(_ context.Context, userIDs []string) error {
	return d.write("DeleteUserCache", userIDs)
}
func (d *clientConfigDeps) GetUserConfig(_ context.Context, userID string) (map[string]string, error) {
	return map[string]string{"user": userID}, nil
}
func (d *clientConfigDeps) GetPage(context.Context, string, string, pagination.Pagination) (int64, []*model.ClientConfig, error) {
	return 1, []*model.ClientConfig{{Key: "k"}}, nil
}

func TestClientConfig_ChangeAndCacheDeletionAreOneTransaction(t *testing.T) {
	ctx := context.Background()
	for write, call := range map[string]func(ClientConfigDatabase) error{
		"Set": func(c ClientConfigDatabase) error { return c.SetUserConfig(ctx, "alice", map[string]string{"k": "v"}) },
		"Del": func(c ClientConfigDatabase) error { return c.DelUserConfig(ctx, "alice", []string{"k"}) },
	} {
		for _, failAt := range []string{"", write, "DeleteUserCache"} {
			t.Run(write+" fail="+failAt, func(t *testing.T) {
				deps, tx := &clientConfigDeps{ctrlCalls: ctrlCalls{failAt: failAt}}, &ctrlTx{}
				err := call(NewClientConfigDatabase(deps, deps, tx))
				if failAt == "" {
					require.NoError(t, err)
					require.Len(t, deps.writes, 2)
					require.Contains(t, deps.writes[0], write+" alice")
					require.Equal(t, "DeleteUserCache [alice]", deps.writes[1])
					return
				}
				require.ErrorIs(t, err, errCtrl)
				require.Equal(t, 1, tx.rolledBack)
			})
		}
	}
}

func TestClientConfig_Queries(t *testing.T) {
	deps := &clientConfigDeps{}
	db := NewClientConfigDatabase(deps, deps, &ctrlTx{})
	got, err := db.GetUserConfig(ctx0, "alice")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"user": "alice"}, got)
	total, list, err := db.GetUserConfigPage(ctx0, "alice", "k", ctrlPage{1, 1})
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Equal(t, "k", list[0].Key)
}

var ctx0 = context.Background()

// ---- push tokens, badges, logs ----

type thirdDeps struct {
	cache.ThirdCache
	database.Log
	ctrlCalls
}

func (d *thirdDeps) SetFcmToken(_ context.Context, account string, platformID int, token string, expire int64) error {
	return d.write("SetFcmToken", account, platformID, token, expire)
}
func (d *thirdDeps) DelFcmToken(_ context.Context, account string, platformID int) error {
	return d.write("DelFcmToken", account, platformID)
}
func (d *thirdDeps) SetUserBadgeUnreadCountSum(_ context.Context, userID string, value int) error {
	return d.write("SetBadge", userID, value)
}
func (d *thirdDeps) Create(_ context.Context, logs []*model.Log) error {
	return d.write("CreateLog", len(logs))
}
func (d *thirdDeps) Delete(_ context.Context, ids []string, userID string) error {
	return d.write("DeleteLog", ids, userID)
}
func (d *thirdDeps) Get(_ context.Context, ids []string, userID string) ([]*model.Log, error) {
	return []*model.Log{{LogID: ids[0], UserID: userID}}, nil
}
func (d *thirdDeps) Search(_ context.Context, keyword string, start, end time.Time, _ pagination.Pagination) (int64, []*model.Log, error) {
	return end.Unix() - start.Unix(), []*model.Log{{FileName: keyword}}, nil
}

func TestThird_PassesValuesThrough(t *testing.T) {
	deps := &thirdDeps{}
	db := NewThirdDatabase(deps, deps)
	require.NoError(t, db.FcmUpdateToken(ctx0, "alice", 2, "device", 100))
	require.NoError(t, db.SetAppBadge(ctx0, "alice", 3))
	require.NoError(t, db.UploadLogs(ctx0, []*model.Log{{}, {}}))
	require.NoError(t, db.DeleteLogs(ctx0, []string{"l1"}, "alice"))
	require.Equal(t, []string{"SetFcmToken alice 2 device 100", "SetBadge alice 3", "CreateLog 2", "DeleteLog [l1] alice"}, deps.writes)

	logs, err := db.GetLogs(ctx0, []string{"l1"}, "alice")
	require.NoError(t, err)
	require.Equal(t, &model.Log{LogID: "l1", UserID: "alice"}, logs[0])
	n, logs, err := db.SearchLogs(ctx0, "word", time.Unix(10, 0), time.Unix(15, 0), ctrlPage{1, 1})
	require.NoError(t, err)
	require.EqualValues(t, 5, n)
	require.Equal(t, "word", logs[0].FileName)
}

func TestPushDatabase(t *testing.T) {
	deps, producer := &thirdDeps{}, &fakeProducer{}
	db := NewPushDatabase(deps, producer)
	require.NoError(t, db.DelFcmToken(ctx0, "alice", 1))
	require.Equal(t, []string{"DelFcmToken alice 1"}, deps.writes)

	msg := newSeqMsgs(7, 1)[0]
	require.NoError(t, db.MsgToOfflinePushMQ(ctx0, "key", []string{"bob", "carol"}, msg))
	var got pbpush.PushMsgReq
	require.NoError(t, proto.Unmarshal(producer.sent[0].value, &got))
	require.Equal(t, "key", producer.sent[0].key)
	require.Equal(t, []string{"bob", "carol"}, got.UserIDs)
	require.True(t, proto.Equal(msg, got.MsgData))
}

// ---- users ----

type userCache struct {
	cache.UserCache
	ctrlLog
	users map[string]*model.User
}

func (c *userCache) DelUsersInfo(userIDs ...string) cache.UserCache {
	c.add("DelUsersInfo", userIDs...)
	return c
}
func (c *userCache) ChainExecDel(ctx context.Context) error { return c.ctrlLog.ChainExecDel(ctx) }
func (c *userCache) GetUserInfo(_ context.Context, userID string) (*model.User, error) {
	if u, ok := c.users[userID]; ok {
		return u, nil
	}
	return nil, errs.ErrRecordNotFound.Wrap()
}
func (c *userCache) GetUsersInfo(_ context.Context, userIDs []string) ([]*model.User, error) {
	var res []*model.User
	for _, id := range userIDs {
		if u, ok := c.users[id]; ok {
			res = append(res, u)
		}
	}
	return res, c.execErr
}

type userDB struct {
	database.User
	ctrlCalls
	users []*model.User
}

func (d *userDB) Create(_ context.Context, users []*model.User) error {
	for _, u := range users {
		if err := d.write("Create", u.UserID, u.Nickname); err != nil {
			return err
		}
	}
	return nil
}
func (d *userDB) UpdateByMap(_ context.Context, userID string, args map[string]any) error {
	return d.write("Update", userID, args)
}
func (d *userDB) Find(_ context.Context, userIDs []string) ([]*model.User, error) {
	if d.failAt == "Find" {
		return nil, errCtrl
	}
	var res []*model.User
	for _, u := range d.users {
		for _, id := range userIDs {
			if id == u.UserID {
				res = append(res, u)
			}
		}
	}
	return res, nil
}
func (d *userDB) TakeGTEAppManagerLevel(_ context.Context, level int64) ([]*model.User, error) {
	return []*model.User{{AppMangerLevel: int32(level)}}, nil
}
func (d *userDB) AddUserCommand(_ context.Context, userID string, Type int32, uuid, value, ex string) error {
	return d.write("AddCommand", userID, Type, uuid, value, ex)
}
func (d *userDB) DeleteUserCommand(_ context.Context, userID string, Type int32, uuid string) error {
	return d.write("DelCommand", userID, Type, uuid)
}
func (d *userDB) UpdateUserCommand(_ context.Context, userID string, Type int32, uuid string, val map[string]any) error {
	return d.write("UpdateCommand", userID, Type, uuid, val)
}
func (d *userDB) GetUserCommand(_ context.Context, _ string, Type int32) ([]*user.CommandInfoResp, error) {
	return []*user.CommandInfoResp{{Type: Type}}, nil
}
func (d *userDB) GetAllUserCommand(context.Context, string) ([]*user.AllCommandInfoResp, error) {
	return []*user.AllCommandInfoResp{{Type: 1}, {Type: 2}}, nil
}

func TestUser_WritesDropTheCache(t *testing.T) {
	users := []*model.User{{UserID: "alice", Nickname: "A"}, {UserID: "bob", Nickname: "B"}}
	for name, tt := range map[string]struct {
		call    func(UserDatabase) error
		deleted string
	}{
		"Create": {func(u UserDatabase) error { return u.Create(ctx0, users) }, "DelUsersInfo alice bob"},
		"Update": {func(u UserDatabase) error { return u.UpdateByMap(ctx0, "alice", map[string]any{"ex": "x"}) }, "DelUsersInfo alice"},
	} {
		t.Run(name, func(t *testing.T) {
			db, c, tx := &userDB{}, &userCache{}, &ctrlTx{}
			require.NoError(t, tt.call(NewUserDatabase(db, c, tx)))
			require.NotEmpty(t, db.writes)
			require.Equal(t, []string{tt.deleted}, c.deleted)
			require.Equal(t, 1, tx.committed)

			db, c, tx = &userDB{ctrlCalls: ctrlCalls{failAt: name}}, &userCache{}, &ctrlTx{}
			require.ErrorIs(t, tt.call(NewUserDatabase(db, c, tx)), errCtrl)
			require.Empty(t, c.deleted)

			c, tx = &userCache{ctrlLog: ctrlLog{execErr: errCtrl}}, &ctrlTx{}
			require.ErrorIs(t, tt.call(NewUserDatabase(&userDB{}, c, tx)), errCtrl)
			require.Equal(t, 1, tx.rolledBack, "a stale cache must not survive a committed change")
		})
	}
}

func TestUser_InitOnceCreatesMissingAndRenamesChanged(t *testing.T) {
	db := &userDB{users: []*model.User{{UserID: "same", Nickname: "S"}, {UserID: "renamed", Nickname: "old"}}}
	input := []*model.User{{UserID: "same", Nickname: "S"}, {UserID: "renamed", Nickname: "new"}, {UserID: "missing", Nickname: "M"}}
	require.NoError(t, NewUserDatabase(db, &userCache{}, &ctrlTx{}).InitOnce(ctx0, input))
	require.Equal(t, []string{"Create missing M", "Update renamed map[nickname:new]"}, db.writes)

	for _, failAt := range []string{"Find", "Create", "Update"} {
		db.failAt = failAt
		require.ErrorIs(t, NewUserDatabase(db, &userCache{}, &ctrlTx{}).InitOnce(ctx0, input), errCtrl, failAt)
	}
	db = &userDB{}
	require.NoError(t, NewUserDatabase(db, &userCache{}, &ctrlTx{}).InitOnce(ctx0, nil))
	require.Empty(t, db.writes)
}

func TestUser_Lookups(t *testing.T) {
	c := &userCache{users: map[string]*model.User{"alice": {UserID: "alice"}, "bob": {UserID: "bob"}}}
	db := NewUserDatabase(&userDB{users: []*model.User{{UserID: "alice"}}}, c, &ctrlTx{})

	users, err := db.FindWithError(ctx0, []string{"alice", "bob", "alice"})
	require.NoError(t, err, "duplicates are not missing users")
	require.Len(t, users, 2)
	_, err = db.FindWithError(ctx0, []string{"alice", "nobody"})
	require.True(t, errs.ErrRecordNotFound.Is(err), "%v", err)
	users, err = db.Find(ctx0, []string{"alice", "nobody"})
	require.NoError(t, err)
	require.Len(t, users, 1)

	u, err := db.GetUserByID(ctx0, "bob")
	require.NoError(t, err)
	require.Equal(t, "bob", u.UserID)
	_, err = db.GetUserByID(ctx0, "nobody")
	require.True(t, errs.ErrRecordNotFound.Is(err))

	for ids, want := range map[string]bool{"alice": true, "nobody": false} {
		exist, err := db.IsExist(ctx0, []string{ids, "other"})
		require.NoError(t, err)
		require.Equal(t, want, exist)
	}
	_, err = NewUserDatabase(&userDB{ctrlCalls: ctrlCalls{failAt: "Find"}}, c, &ctrlTx{}).IsExist(ctx0, []string{"alice"})
	require.ErrorIs(t, err, errCtrl)

	system, err := db.FindSystemAccount(ctx0)
	require.NoError(t, err)
	require.EqualValues(t, constant.AppNotificationAdmin, system[0].AppMangerLevel)
	c.execErr = errCtrl
	_, err = db.FindWithError(ctx0, []string{"alice"})
	require.ErrorIs(t, err, errCtrl)
}

func TestUser_Commands(t *testing.T) {
	d := &userDB{}
	db := NewUserDatabase(d, &userCache{}, &ctrlTx{})
	require.NoError(t, db.AddUserCommand(ctx0, "alice", 1, "u1", "v", "ex"))
	require.NoError(t, db.UpdateUserCommand(ctx0, "alice", 1, "u1", map[string]any{"value": "w"}))
	require.NoError(t, db.DeleteUserCommand(ctx0, "alice", 1, "u1"))
	require.Equal(t, []string{"AddCommand alice 1 u1 v ex", "UpdateCommand alice 1 u1 map[value:w]", "DelCommand alice 1 u1"}, d.writes)
	one, err := db.GetUserCommands(ctx0, "alice", 5)
	require.NoError(t, err)
	require.EqualValues(t, 5, one[0].Type)
	all, err := db.GetAllUserCommands(ctx0, "alice")
	require.NoError(t, err)
	require.Len(t, all, 2)
}

// KNOWN ISSUE, current behavior.
// Renaming an existing system account at startup must also drop its cache. The old nickname is
// shown until the cache expires.
func TestKnownIssue_InitOnceKeepsTheOldNicknameCached(t *testing.T) {
	db, c := &userDB{users: []*model.User{{UserID: "admin", Nickname: "old"}}}, &userCache{}
	require.NoError(t, NewUserDatabase(db, c, &ctrlTx{}).InitOnce(ctx0, []*model.User{{UserID: "admin", Nickname: "new"}}))
	require.Equal(t, []string{"Update admin map[nickname:new]"}, db.writes)
	require.Empty(t, c.deleted)
}

// KNOWN ISSUE, current behavior.
// The caller must learn that the offline push could not be queued. The error is shadowed, so the
// lost push looks like a success and is missing from the failure metric.
func TestKnownIssue_FailedOfflinePushQueueLooksSuccessful(t *testing.T) {
	db := NewPushDatabase(&thirdDeps{}, &fakeProducer{err: errCtrl})
	require.NoError(t, db.MsgToOfflinePushMQ(ctx0, "key", []string{"bob"}, newSeqMsgs(1, 1)[0]))
}
