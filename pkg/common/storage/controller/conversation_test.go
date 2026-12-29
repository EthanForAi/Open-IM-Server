package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/db/pagination"
)

type convCache struct {
	cache.ConversationCache
	ctrlLog
	ids map[string][]string
	err error
}

func (c *convCache) CloneConversationCache() cache.ConversationCache { return c }
func (c *convCache) ChainExecDel(ctx context.Context) error          { return c.ctrlLog.ChainExecDel(ctx) }

// del records one entry per ID, so that the order and grouping of the calls do not matter.
func (c *convCache) del(name string, ids ...string) cache.ConversationCache {
	for _, id := range ids {
		c.add(name, id)
	}
	return c
}
func (c *convCache) DelConversations(owner string, ids ...string) cache.ConversationCache {
	return c.del("conversation "+owner, ids...)
}
func (c *convCache) DelUsersConversation(id string, owners ...string) cache.ConversationCache {
	for _, owner := range owners {
		c.add("conversation", owner, id)
	}
	return c
}
func (c *convCache) DelConversationIDs(ids ...string) cache.ConversationCache {
	return c.del("ids", ids...)
}
func (c *convCache) DelUserConversationIDsHash(ids ...string) cache.ConversationCache {
	return c.del("idsHash", ids...)
}
func (c *convCache) DelConversationVersionUserIDs(ids ...string) cache.ConversationCache {
	return c.del("version", ids...)
}
func (c *convCache) DelConversationNotNotifyMessageUserIDs(ids ...string) cache.ConversationCache {
	return c.del("notNotify", ids...)
}
func (c *convCache) DelUserPinnedConversations(ids ...string) cache.ConversationCache {
	return c.del("pinned", ids...)
}
func (c *convCache) DelConversationNotReceiveMessageUserIDs(ids ...string) cache.ConversationCache {
	return c.del("notReceive", ids...)
}
func (c *convCache) DelSuperGroupRecvMsgNotNotifyUserIDs(id string) cache.ConversationCache {
	return c.del("groupNotNotify", id)
}
func (c *convCache) DelSuperGroupRecvMsgNotNotifyUserIDsHash(id string) cache.ConversationCache {
	return c.del("groupNotNotifyHash", id)
}
func (c *convCache) DelUserAllHasReadSeqs(owner string, ids ...string) cache.ConversationCache {
	return c.del("readSeq "+owner, ids...)
}
func (c *convCache) GetUserConversationIDs(_ context.Context, userID string) ([]string, error) {
	return c.ids[userID], c.err
}
func (c *convCache) GetConversation(_ context.Context, userID, id string) (*model.Conversation, error) {
	if id == "broken" {
		return nil, errCtrl
	}
	return &model.Conversation{OwnerUserID: userID, ConversationID: id}, nil
}
func (c *convCache) GetUserNotNotifyConversationIDs(context.Context, string) ([]string, error) {
	return []string{"quiet"}, c.err
}
func (c *convCache) GetPinnedConversationIDs(context.Context, string) ([]string, error) {
	return []string{"pinned"}, c.err
}

// convDB knows which users already have the conversation.
type convDB struct {
	database.Conversation
	ctrlCalls
	owners  []string
	created []*model.Conversation
}

func (d *convDB) FindUserID(_ context.Context, userIDs, _ []string) (res []string, err error) {
	if d.failAt == "FindUserID" {
		return nil, errCtrl
	}
	for _, id := range userIDs {
		for _, owner := range d.owners {
			if id == owner {
				res = append(res, id)
			}
		}
	}
	return res, nil
}
func (d *convDB) Find(_ context.Context, owner string, ids []string) (res []*model.Conversation, err error) {
	if d.failAt == "Find" {
		return nil, errCtrl
	}
	for _, o := range d.owners {
		if o == owner+"/"+ids[0] {
			res = append(res, &model.Conversation{OwnerUserID: owner, ConversationID: ids[0]})
		}
	}
	return res, nil
}
func (d *convDB) Create(_ context.Context, list []*model.Conversation) error {
	d.created = append(d.created, list...)
	return d.write("Create", len(list))
}
func (d *convDB) Update(_ context.Context, c *model.Conversation) error {
	return d.write("Update", c.OwnerUserID, c.ConversationID)
}
func (d *convDB) UpdateByMap(_ context.Context, userIDs []string, id string, args map[string]any) (int64, error) {
	if len(userIDs) == 0 {
		return 0, nil // same as the real one
	}
	return 0, d.write("UpdateByMap", userIDs, id, args)
}
func (d *convDB) UpdateUserConversations(_ context.Context, userID string, args map[string]any) ([]*model.Conversation, error) {
	return []*model.Conversation{{OwnerUserID: "bob", ConversationID: "c1"}, {OwnerUserID: "carol", ConversationID: "c2"}}, d.write("UpdateAll", userID, args)
}
func (d *convDB) DeleteUsersConversations(_ context.Context, userID string, ids []string) error {
	return d.write("DeleteAll", userID, ids)
}
func (d *convDB) PageConversationIDs(_ context.Context, p pagination.Pagination) ([]string, error) {
	return []string{"page"}, nil
}

type convFixture struct {
	db    ConversationDatabase
	d     *convDB
	cache *convCache
	tx    *ctrlTx
}

func newConvFixture(owners ...string) *convFixture {
	x := &convFixture{d: &convDB{owners: owners}, cache: &convCache{ids: map[string][]string{}}, tx: &ctrlTx{}}
	x.db = NewConversationDatabase(x.d, x.cache, x.tx)
	return x
}

func (x *convFixture) requireRollback(t *testing.T, err error) {
	t.Helper()
	require.ErrorIs(t, err, errCtrl)
	require.Equal(t, 1, x.tx.rolledBack)
	require.Empty(t, x.cache.deleted)
}

func TestSetUsersConversationField_UpdatesOwnersAndCreatesForOthers(t *testing.T) {
	x := newConvFixture("alice")
	conv := &model.Conversation{ConversationID: "sg_g1", GroupID: "g1", ConversationType: constant.ReadGroupChatType, RecvMsgOpt: 2}
	fields := map[string]any{"recv_msg_opt": 2, "is_pinned": true, "has_read_seq": 5}
	require.NoError(t, x.db.SetUsersConversationFieldTx(ctx0, []string{"alice", "bob"}, conv, fields))

	require.Equal(t, []string{"UpdateByMap [alice] sg_g1 map[has_read_seq:5 is_pinned:true recv_msg_opt:2]", "Create 1"}, x.d.writes)
	require.Equal(t, "bob", x.d.created[0].OwnerUserID)
	require.EqualValues(t, 2, x.d.created[0].RecvMsgOpt)
	require.False(t, x.d.created[0].CreateTime.IsZero())
	require.Empty(t, conv.OwnerUserID, "the caller's value is not changed")
	require.Subset(t, x.cache.deleted, []string{
		"groupNotNotify g1", "groupNotNotifyHash g1", "conversation alice sg_g1", "readSeq alice sg_g1", "version alice",
		"notReceive sg_g1", "notNotify alice", "notNotify bob", "pinned alice", "pinned bob", "ids bob", "idsHash bob",
	})
}

func TestSetUsersConversationField_DropsOnlyWhatChanged(t *testing.T) {
	x := newConvFixture("alice")
	require.NoError(t, x.db.SetUsersConversationFieldTx(ctx0, []string{"alice"}, &model.Conversation{ConversationID: "si_1"}, map[string]any{"ex": "x"}))
	require.ElementsMatch(t, []string{"conversation alice si_1", "version alice"}, x.cache.deleted)
}

func TestSetUsersConversationField_Failures(t *testing.T) {
	for _, failAt := range []string{"FindUserID", "UpdateByMap", "Create", "cache"} {
		x := newConvFixture("alice")
		x.d.failAt = failAt
		if failAt == "cache" {
			x.cache.execErr = errCtrl
		}
		x.requireRollback(t, x.db.SetUsersConversationFieldTx(ctx0, []string{"alice", "bob"}, &model.Conversation{ConversationID: "c"}, map[string]any{"ex": 1}))
	}
}

func TestUpdateUserConversations_DropsEveryChangedOwner(t *testing.T) {
	x := newConvFixture()
	require.NoError(t, x.db.UpdateUserConversations(ctx0, "alice", map[string]any{"ex": 1}))
	require.ElementsMatch(t, []string{"conversation bob c1", "version bob", "conversation carol c2", "version carol"}, x.cache.deleted)
	x = newConvFixture()
	x.d.failAt = "UpdateAll"
	require.ErrorIs(t, x.db.UpdateUserConversations(ctx0, "alice", nil), errCtrl)
	require.Empty(t, x.cache.deleted)
}

func TestUpdateUsersConversationField(t *testing.T) {
	for name, tt := range map[string]struct {
		args  map[string]any
		extra []string
	}{
		"plain field": {map[string]any{"ex": 1}, nil},
		"mute":        {map[string]any{"recv_msg_opt": 1}, []string{"notReceive c", "notNotify alice", "notNotify bob"}},
		"pin":         {map[string]any{"is_pinned": true}, []string{"pinned alice", "pinned bob"}},
	} {
		t.Run(name, func(t *testing.T) {
			x := newConvFixture()
			require.NoError(t, x.db.UpdateUsersConversationField(ctx0, []string{"alice", "bob"}, "c", tt.args))
			require.ElementsMatch(t, append(tt.extra, "conversation alice c", "conversation bob c", "version alice", "version bob"), x.cache.deleted)
		})
	}
	x := newConvFixture()
	x.d.failAt = "UpdateByMap"
	require.ErrorIs(t, x.db.UpdateUsersConversationField(ctx0, []string{"alice"}, "c", nil), errCtrl)
	require.Empty(t, x.cache.deleted)
}

func TestCreateConversation(t *testing.T) {
	list := []*model.Conversation{
		{OwnerUserID: "alice", ConversationID: "c1", RecvMsgOpt: constant.ReceiveNotNotifyMessage},
		{OwnerUserID: "bob", ConversationID: "c1", IsPinned: true},
	}
	x := newConvFixture()
	require.NoError(t, x.db.CreateConversation(ctx0, list))
	require.Equal(t, []string{"Create 2"}, x.d.writes)
	require.ElementsMatch(t, []string{
		"conversation alice c1", "conversation bob c1", "notReceive c1", "notReceive c1", "ids alice", "ids bob",
		"idsHash alice", "idsHash bob", "version alice", "version bob", "notNotify alice", "pinned bob",
	}, x.cache.deleted)
	x = newConvFixture()
	x.d.failAt = "Create"
	require.ErrorIs(t, x.db.CreateConversation(ctx0, list), errCtrl)
	require.Empty(t, x.cache.deleted)
}

func TestSyncPeerUserPrivateConversation(t *testing.T) {
	input := []*model.Conversation{{OwnerUserID: "alice", UserID: "bob", ConversationID: "c", IsPrivateChat: true}}
	x := newConvFixture("alice")
	require.NoError(t, x.db.SyncPeerUserPrivateConversationTx(ctx0, input))
	require.Equal(t, []string{"UpdateByMap [alice] c map[is_private_chat:true]", "Create 1"}, x.d.writes)
	peer := x.d.created[0]
	require.Equal(t, []string{"bob", "alice", "c"}, []string{peer.OwnerUserID, peer.UserID, peer.ConversationID})
	require.True(t, peer.IsPrivateChat)
	require.ElementsMatch(t, []string{"version alice", "version bob", "conversation alice c", "ids bob", "idsHash bob"}, x.cache.deleted)

	for _, failAt := range []string{"FindUserID", "UpdateByMap", "Create"} {
		x = newConvFixture("alice")
		x.d.failAt = failAt
		x.requireRollback(t, x.db.SyncPeerUserPrivateConversationTx(ctx0, input))
	}
}

func TestSetUserConversations(t *testing.T) {
	conv := &model.Conversation{OwnerUserID: "alice", ConversationID: "c", GroupID: "g1"}
	t.Run("existing", func(t *testing.T) {
		x := newConvFixture("alice/c")
		require.NoError(t, x.db.SetUserConversations(ctx0, "alice", []*model.Conversation{conv}))
		require.Equal(t, []string{"Update alice c"}, x.d.writes)
		require.ElementsMatch(t, []string{"version alice", "notNotify alice", "pinned alice", "groupNotNotify g1", "groupNotNotifyHash g1", "conversation alice c"}, x.cache.deleted)
	})
	t.Run("new", func(t *testing.T) {
		x := newConvFixture()
		require.NoError(t, x.db.SetUserConversations(ctx0, "alice", []*model.Conversation{conv}))
		require.Equal(t, []string{"Create 1"}, x.d.writes)
		require.Subset(t, x.cache.deleted, []string{"ids alice", "idsHash alice", "notReceive c", "version alice"})
	})
	for failAt, owner := range map[string]string{"Find": "", "Update": "alice/c", "Create": ""} {
		x := newConvFixture(owner)
		x.d.failAt = failAt
		x.requireRollback(t, x.db.SetUserConversations(ctx0, "alice", []*model.Conversation{conv}))
	}
}

func TestCreateGroupChatConversation(t *testing.T) {
	tpl := &model.Conversation{ConversationID: "sg_g1", ConversationType: constant.ReadGroupChatType, MaxSeq: 0, MinSeq: 3, Ex: "ex"}
	x := newConvFixture("alice")
	require.NoError(t, x.db.CreateGroupChatConversation(ctx0, "g1", []string{"alice", "bob"}, tpl))
	require.Equal(t, []string{"Create 1", "UpdateByMap [alice] sg_g1 map[max_seq:0]"}, x.d.writes, "a member who comes back can read new messages again")
	got := x.d.created[0]
	require.Equal(t, []string{"bob", "g1", "sg_g1", "ex"}, []string{got.OwnerUserID, got.GroupID, got.ConversationID, got.Ex})
	require.EqualValues(t, 3, got.MinSeq)
	require.Subset(t, x.cache.deleted, []string{"conversation bob sg_g1", "notReceive sg_g1", "ids bob", "idsHash bob", "conversation alice sg_g1"})
	require.NotContains(t, x.cache.deleted, "ids alice")

	for _, failAt := range []string{"FindUserID", "Create", "UpdateByMap"} {
		x = newConvFixture("alice")
		x.d.failAt = failAt
		x.requireRollback(t, x.db.CreateGroupChatConversation(ctx0, "g1", []string{"alice", "bob"}, tpl))
	}
}

func TestDeleteUsersConversations(t *testing.T) {
	x := newConvFixture()
	require.NoError(t, x.db.DeleteUsersConversations(ctx0, "alice", []string{"c1", "c2"}))
	require.Equal(t, []string{"DeleteAll alice [c1 c2]"}, x.d.writes)
	require.ElementsMatch(t, []string{"conversation alice c1", "conversation alice c2", "version alice", "ids alice", "idsHash alice", "notNotify alice", "pinned alice"}, x.cache.deleted)
	x = newConvFixture()
	x.d.failAt = "DeleteAll"
	x.requireRollback(t, x.db.DeleteUsersConversations(ctx0, "alice", []string{"c1"}))
}

func TestGetOwnerConversation_Paging(t *testing.T) {
	x := newConvFixture()
	x.cache.ids["alice"] = []string{"c1", "c2", "c3"}
	for _, tt := range []struct {
		page ctrlPage
		want []string
	}{{ctrlPage{1, 2}, []string{"c1", "c2"}}, {ctrlPage{2, 2}, []string{"c3"}}, {ctrlPage{3, 2}, []string{}}} {
		total, list, err := x.db.GetOwnerConversation(ctx0, "alice", tt.page)
		require.NoError(t, err)
		require.EqualValues(t, 3, total)
		got := []string{}
		for _, c := range list {
			got = append(got, c.ConversationID)
		}
		require.Equal(t, tt.want, got)
	}
	x.cache.ids["alice"] = []string{"broken"}
	_, _, err := x.db.GetOwnerConversation(ctx0, "alice", ctrlPage{1, 2})
	require.ErrorIs(t, err, errCtrl)
	x.cache.err = errCtrl
	_, _, err = x.db.GetOwnerConversation(ctx0, "alice", ctrlPage{1, 2})
	require.ErrorIs(t, err, errCtrl)
}

func TestConversation_IDLists(t *testing.T) {
	x := newConvFixture()
	quiet, err := x.db.GetNotNotifyConversationIDs(ctx0, "alice")
	require.NoError(t, err)
	require.Equal(t, []string{"quiet"}, quiet)
	pinned, err := x.db.GetPinnedConversationIDs(ctx0, "alice")
	require.NoError(t, err)
	require.Equal(t, []string{"pinned"}, pinned)
	page, err := x.db.PageConversationIDs(ctx0, ctrlPage{1, 1})
	require.NoError(t, err)
	require.Equal(t, []string{"page"}, page)
	x.cache.err = errCtrl
	_, err = x.db.GetNotNotifyConversationIDs(ctx0, "alice")
	require.ErrorIs(t, err, errCtrl)
	_, err = x.db.GetPinnedConversationIDs(ctx0, "alice")
	require.ErrorIs(t, err, errCtrl)
}

// KNOWN ISSUE, current behavior.
// Changing a setting for a user without the conversation creates it, and all lists derived from it
// must be refreshed. The version cache stays (the user's devices do not sync the new conversation),
// the mute and pin lists stay (a muted group keeps sending offline pushes), and the conversation
// key is built with user and conversation swapped.
func TestKnownIssue_SettingAMissingConversationKeepsStaleCaches(t *testing.T) {
	x := newConvFixture()
	fields := map[string]any{"recv_msg_opt": constant.ReceiveNotNotifyMessage, "is_pinned": true}
	require.NoError(t, x.db.SetUsersConversationFieldTx(ctx0, []string{"bob"}, &model.Conversation{ConversationID: "c", RecvMsgOpt: constant.ReceiveNotNotifyMessage, IsPinned: true}, fields))
	require.Equal(t, []string{"Create 1"}, x.d.writes)
	require.ElementsMatch(t, []string{"ids bob", "idsHash bob", "conversation c bob"}, x.cache.deleted)
}

// KNOWN ISSUE, current behavior.
// Creating or changing a group conversation raises the user's version, so the cached version must
// be dropped. It stays, and an incremental sync reports "nothing new" until the cache expires.
func TestKnownIssue_NewGroupConversationIsNotSynced(t *testing.T) {
	x := newConvFixture("alice")
	require.NoError(t, x.db.CreateGroupChatConversation(ctx0, "g1", []string{"alice", "bob"}, &model.Conversation{ConversationID: "sg_g1"}))
	require.NotContains(t, x.cache.deleted, "version alice")
	require.NotContains(t, x.cache.deleted, "version bob")
}

// KNOWN ISSUE, current behavior.
// Muting an existing conversation must refresh the list of users who do not get offline pushes.
// SetUserConversations only does so for new conversations.
func TestKnownIssue_MutingThroughSetConversationHasNoEffectOnPush(t *testing.T) {
	x := newConvFixture("alice/c")
	require.NoError(t, x.db.SetUserConversations(ctx0, "alice", []*model.Conversation{{OwnerUserID: "alice", ConversationID: "c", RecvMsgOpt: constant.ReceiveNotNotifyMessage}}))
	require.NotContains(t, x.cache.deleted, "notReceive c")
}
