package group

import (
	"context"
	"testing"
	"time"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/mcontext"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/versionctx"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
)

// Clients use the version in the tips to see whether they missed something. It must be the newest one the request wrote
// for the members of this group.
func TestGroupNotification_CarriesMemberVersion(t *testing.T) {
	withVersions := func(op string) context.Context {
		ctx := versionctx.WithVersionLog(asUser(op))
		doc := func(id byte, did string, version uint, logs ...model.VersionLogElem) *model.VersionLog {
			return &model.VersionLog{ID: envObjectID(id), DID: did, Version: version, Logs: logs}
		}
		versionctx.GetVersionLog(ctx).Append(
			versionctx.Collection{Name: database.GroupMemberVersionName, Doc: doc(1, envGroup, 6)},
			versionctx.Collection{Name: database.GroupMemberVersionName, Doc: doc(1, envGroup, 7, model.VersionLogElem{EID: model.VersionSortChangeID, Version: 7})},
			versionctx.Collection{Name: database.GroupMemberVersionName, Doc: doc(2, "other", 8)},
			versionctx.Collection{Name: database.GroupJoinVersionName, Doc: doc(3, envGroup, 9)},
		)
		return ctx
	}
	for _, tt := range []struct {
		name string
		call func(e *groupEnv, ctx context.Context) error
		sort uint64 // only the tips about a changed member have it
	}{
		{"kick", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.KickGroupMember(ctx, &pbgroup.KickGroupMemberReq{GroupID: envGroup, KickedUserIDs: []string{"member1"}})
			return err
		}, 0},
		{"quit", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.QuitGroup(mcontext.WithOpUserIDContext(ctx, "member1"), &pbgroup.QuitGroupReq{GroupID: envGroup})
			return err
		}, 0},
		{"transfer", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.TransferGroupOwner(ctx, &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "owner", NewOwnerUserID: "member1"})
			return err
		}, 0},
		{"invite", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.InviteUserToGroup(ctx, &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1"}})
			return err
		}, 0},
		{"mute group", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.MuteGroup(ctx, &pbgroup.MuteGroupReq{GroupID: envGroup})
			return err
		}, 0},
		{"unmute group", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.CancelMuteGroup(ctx, &pbgroup.CancelMuteGroupReq{GroupID: envGroup})
			return err
		}, 0},
		{"mute member", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.MuteGroupMember(ctx, &pbgroup.MuteGroupMemberReq{GroupID: envGroup, UserID: "member1", MutedSeconds: 1})
			return err
		}, 0},
		{"unmute member", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.CancelMuteGroupMember(ctx, &pbgroup.CancelMuteGroupMemberReq{GroupID: envGroup, UserID: "member1"})
			return err
		}, 0},
		{"set info", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.SetGroupInfo(ctx, &pbgroup.SetGroupInfoReq{GroupInfoForSet: &sdkws.GroupInfoForSet{GroupID: envGroup, FaceURL: "f"}})
			return err
		}, 0},
		{"set name", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.SetGroupInfo(ctx, &pbgroup.SetGroupInfoReq{GroupInfoForSet: &sdkws.GroupInfoForSet{GroupID: envGroup, GroupName: "n"}})
			return err
		}, 0},
		{"set announcement", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.SetGroupInfo(ctx, &pbgroup.SetGroupInfoReq{GroupInfoForSet: &sdkws.GroupInfoForSet{GroupID: envGroup, Notification: "a"}})
			return err
		}, 0},
		{"rename member", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.SetGroupMemberInfo(ctx, &pbgroup.SetGroupMemberInfoReq{Members: []*pbgroup.SetGroupMemberInfo{envNickname(envGroup, "member1")}})
			return err
		}, 7},
		{"member to admin", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.SetGroupMemberInfo(ctx, &pbgroup.SetGroupMemberInfoReq{Members: []*pbgroup.SetGroupMemberInfo{envRole(envGroup, "member1", constant.GroupAdmin)}})
			return err
		}, 7},
		{"admin to member", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.SetGroupMemberInfo(ctx, &pbgroup.SetGroupMemberInfoReq{Members: []*pbgroup.SetGroupMemberInfo{envRole(envGroup, "admin1", constant.GroupOrdinaryUsers)}})
			return err
		}, 7},
		{"user changed his info", func(e *groupEnv, ctx context.Context) error {
			_, err := e.s.NotificationUserInfoUpdate(ctx, &pbgroup.NotificationUserInfoUpdateReq{UserID: "member1", NewUserInfo: &sdkws.UserInfo{UserID: "member1"}})
			return err
		}, 7},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			require.NoError(t, tt.call(e, withVersions("owner")))
			sent := e.notices()
			require.Len(t, sent, 1)
			var tips struct {
				GroupMemberVersion   uint64 `json:"groupMemberVersion"`
				GroupMemberVersionID string `json:"groupMemberVersionID"`
				GroupSortVersion     uint64 `json:"groupSortVersion"`
			}
			sent[0].decode(t, &tips)
			require.EqualValues(t, 7, tips.GroupMemberVersion)
			require.Equal(t, envObjectID(1).Hex(), tips.GroupMemberVersionID)
			require.Equal(t, tt.sort, tips.GroupSortVersion)
		})
	}
}

func TestFillUserByUserID(t *testing.T) {
	e := newGroupEnv(t)
	e.db.member(envGroup, "member1").Nickname = "own"
	fill := func(userID, groupID string) (*sdkws.GroupMemberFullInfo, error) {
		var got *sdkws.GroupMemberFullInfo
		err := e.s.notification.fillUserByUserID(asUser("owner"), userID, &got, groupID)
		return got, err
	}
	for _, tt := range []struct {
		name, user, group, nickname string
		role, level                 int32
	}{
		{"member with a group nickname", "member1", envGroup, "own", constant.GroupOrdinaryUsers, 0},
		{"member without group nickname", "admin1", envGroup, "nick-admin1", constant.GroupAdmin, 0},
		{"app admin", envAdmin, envGroup, "nick-" + envAdmin, constant.GroupAdmin, constant.AppAdmin},
		{"not a member", "stranger1", envGroup, "nick-stranger1", 0, 0},
		{"no group", "member1", "", "nick-member1", 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := fill(tt.user, tt.group)
			require.NoError(t, err)
			require.Equal(t, tt.user, got.UserID)
			require.Equal(t, tt.group, got.GroupID)
			require.Equal(t, tt.nickname, got.Nickname)
			require.Equal(t, "face-"+tt.user, got.FaceURL)
			require.Equal(t, tt.role, got.RoleLevel)
			require.Equal(t, tt.level, got.AppMangerLevel)
		})
	}
	t.Run("unknown user", func(t *testing.T) {
		_, err := fill("nobody", envGroup)
		requireEnvCode(t, codeUserNotFound, err)
	})
	t.Run("no target", func(t *testing.T) {
		requireEnvCode(t, codeInternal, e.s.notification.fillUserByUserID(asUser("owner"), "owner", nil, envGroup))
	})
	t.Run("database fails", func(t *testing.T) {
		e.db.fail["TakeGroupMember"] = errEnvDown
		_, err := fill("member1", envGroup)
		require.ErrorIs(t, err, errEnvDown)
	})
}

func TestPopulateGroupMember(t *testing.T) {
	e := newGroupEnv(t)
	members := []*model.GroupMember{
		{UserID: "member1"}, {UserID: "member2", Nickname: "own"}, {UserID: "admin1", FaceURL: "own"},
		{UserID: "admin2", Nickname: "own", FaceURL: "own"}, {UserID: "deleted"},
	}
	require.NoError(t, e.s.notification.PopulateGroupMember(asUser("owner"), members...))
	got := [][2]string{}
	for _, m := range members {
		got = append(got, [2]string{m.Nickname, m.FaceURL})
	}
	require.Equal(t, [][2]string{{"nick-member1", "face-member1"}, {"own", "face-member2"}, {"nick-admin1", "own"}, {"own", "own"}, {"", ""}}, got)

	e.users.err = errEnvDown
	require.NoError(t, e.s.notification.PopulateGroupMember(asUser("owner")))
	require.NoError(t, e.s.notification.PopulateGroupMember(asUser("owner"), members[3])) // nothing to look up
	require.ErrorIs(t, e.s.notification.PopulateGroupMember(asUser("owner"), members[4]), errEnvDown)
}

// The operator of a bulk notification may be the user, the app admin, another member or nobody in the group.
func TestGroupMemberInfoSetNotificationBulk_Operator(t *testing.T) {
	for _, tt := range []struct {
		name, op string
		role     int32
		level    int32
	}{
		{"user himself", "member1", constant.GroupOrdinaryUsers, 0},
		{"app admin", envAdmin, constant.GroupAdmin, constant.AppAdmin},
		{"group admin", "admin1", constant.GroupAdmin, 0},
		{"outsider", "stranger1", 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.addGroup("left", map[string]int32{"owner": constant.GroupOwner})
			require.NoError(t, e.s.notification.GroupMemberInfoSetNotificationBulk(asUser(tt.op), []string{envGroup, "left"}, e.users.users["member1"]))
			var tips sdkws.GroupMemberInfoSetTips
			n := e.notice(constant.GroupMemberInfoSetNotification, &tips) // nothing for a group he is not in
			require.Equal(t, envGroup, n.RecvID)
			require.Equal(t, envGroup, tips.OpUser.GroupID)
			require.Equal(t, tt.op, tips.OpUser.UserID)
			require.Equal(t, "nick-"+tt.op, tips.OpUser.Nickname)
			require.Equal(t, tt.role, tips.OpUser.RoleLevel)
			require.Equal(t, tt.level, tips.OpUser.AppMangerLevel)
			require.Equal(t, "member1", tips.ChangedUser.UserID)
			require.Equal(t, "nick-member1", tips.ChangedUser.Nickname)
		})
	}
}

// The new nickname is stored already, so failing to tell the groups must not fail the request.
func TestNotificationUserInfoUpdate_NotificationFails(t *testing.T) {
	e := newGroupEnv(t)
	e.db.fail["FindGroupMemberNums"] = errEnvDown
	_, err := e.s.NotificationUserInfoUpdate(asUser("member1"), &pbgroup.NotificationUserInfoUpdateReq{UserID: "member1", NewUserInfo: e.users.users["member1"]})
	require.NoError(t, err)
	require.Empty(t, e.notices())
	require.Equal(t, []string{envGroup}, e.db.hashDeleted)
}

// sendMessage decides whether a dismissed group, a kick or a new member shows up as a message in the conversation.
func TestGroupNotification_SendMessageOption(t *testing.T) {
	for name, call := range map[string]func(e *groupEnv, send *bool) error{
		"kick": func(e *groupEnv, send *bool) error {
			_, err := e.s.KickGroupMember(asUser("owner"), &pbgroup.KickGroupMemberReq{GroupID: envGroup, KickedUserIDs: []string{"member1"}, SendMessage: send})
			return err
		},
		"dismiss": func(e *groupEnv, send *bool) error {
			_, err := e.s.DismissGroup(asUser("owner"), &pbgroup.DismissGroupReq{GroupID: envGroup, SendMessage: send})
			return err
		},
		"invite": func(e *groupEnv, send *bool) error {
			_, err := e.s.InviteUserToGroup(asUser("owner"), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1"}, SendMessage: send})
			return err
		},
		"create": func(e *groupEnv, send *bool) error {
			req := envCreateReq()
			req.SendMessage = send
			_, err := e.s.CreateGroup(asUser("stranger1"), req)
			return err
		},
	} {
		for option, send := range map[string]*bool{"on": envPtr(true), "off": envPtr(false), "left out": nil} {
			t.Run(name+"/"+option, func(t *testing.T) {
				e := newGroupEnv(t)
				require.NoError(t, call(e, send))
				sent := e.notices()
				require.Len(t, sent, 1)
				// The configuration, which is off here, decides when the caller does not.
				require.Equal(t, send != nil && *send, sent[0].Data.Options[constant.IsSendMsg])
			})
		}
	}
}

type envMsgSender struct {
	msg.MsgClient
	sent chan *msg.SendMsgReq
	err  error
}

func (m *envMsgSender) SendMsg(_ context.Context, in *msg.SendMsgReq, _ ...grpc.CallOption) (*msg.SendMsgResp, error) {
	m.sent <- in
	return &msg.SendMsgResp{}, m.err
}

// The sender built for the real service reaches the message service, and its failure does not fail the operation.
func TestNewNotificationSender(t *testing.T) {
	for name, failure := range map[string]error{"sent": nil, "message service is down": errEnvDown} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			sender := &envMsgSender{sent: make(chan *msg.SendMsgReq, 1), err: failure}
			e.s.notification = NewNotificationSender(e.db, e.cfg, e.s.userClient, &rpcli.MsgClient{MsgClient: sender}, e.s.conversationClient)
			_, err := e.s.MuteGroup(asUser("admin1"), &pbgroup.MuteGroupReq{GroupID: envGroup})
			require.NoError(t, err)
			select {
			case req := <-sender.sent:
				require.Equal(t, "admin1", req.MsgData.SendID)
				require.Equal(t, envGroup, req.MsgData.GroupID)
				require.EqualValues(t, constant.GroupMutedNotification, req.MsgData.ContentType)
				require.EqualValues(t, constant.ReadGroupChatType, req.MsgData.SessionType)
			case <-time.After(5 * time.Second):
				t.Fatal("nothing was sent")
			}
		})
	}
}
