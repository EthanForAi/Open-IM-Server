package group

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

func TestKickGroupMember_RemovesAndNotifies(t *testing.T) {
	e := newGroupEnv(t)
	send := true
	_, err := e.s.KickGroupMember(asUser("owner"), &pbgroup.KickGroupMemberReq{GroupID: envGroup, KickedUserIDs: []string{"member1", "admin2"}, SendMessage: &send})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"owner", "admin1", "member2"}, e.db.userIDs(envGroup))
	// The removed users keep the history up to the current message.
	require.Equal(t, map[string]int64{"member1": 100, "admin2": 100}, e.conv.maxSeqs)
	var tips sdkws.MemberKickedTips
	n := e.notice(constant.MemberKickedNotification, &tips)
	require.Equal(t, envGroup, n.RecvID)
	require.True(t, n.Data.Options[constant.IsSendMsg])
	require.Equal(t, "owner", tips.OpUser.UserID)
	require.Equal(t, "owner", tips.Group.OwnerUserID)
	require.EqualValues(t, 3, tips.Group.MemberCount)
	require.Len(t, tips.KickedUserList, 2)
	require.Equal(t, "member1", tips.KickedUserList[0].UserID)
	require.Equal(t, "nick-member1", tips.KickedUserList[0].Nickname)
	require.Equal(t, "admin2", tips.KickedUserList[1].UserID)
}

func TestKickGroupMember_ByAppAdminOutsideTheGroup(t *testing.T) {
	e := newGroupEnv(t)
	_, err := e.s.KickGroupMember(asUser(envAdmin), &pbgroup.KickGroupMemberReq{GroupID: envGroup, KickedUserIDs: []string{"member1"}})
	require.NoError(t, err)
	var tips sdkws.MemberKickedTips
	e.notice(constant.MemberKickedNotification, &tips)
	require.Equal(t, envAdmin, tips.OpUser.UserID)
	require.EqualValues(t, constant.AppAdmin, tips.OpUser.AppMangerLevel)
}

func TestKickGroupMember_RejectsInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name  string
		group string
		users []string
		code  int
	}{
		{"nobody", envGroup, nil, codeArgs},
		{"user repeated", envGroup, []string{"member1", "member1"}, codeArgs},
		{"self", envGroup, []string{"member1", "admin1"}, codeArgs},
		{"owner among others", envGroup, []string{"member1", "owner"}, codeArgs},
		{"one is not a member", envGroup, []string{"member1", "stranger1"}, codeUserNotFound},
		{"one is an admin", envGroup, []string{"member1", "admin2"}, codeNoPermission},
		{"unknown group", "nope", []string{"member1"}, codeNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			_, err := e.s.KickGroupMember(asUser("admin1"), &pbgroup.KickGroupMemberReq{GroupID: tt.group, KickedUserIDs: tt.users})
			requireEnvCode(t, tt.code, err)
			e.requireUntouched()
		})
	}
	t.Run("operator has an unknown role", func(t *testing.T) {
		e := newGroupEnv(t)
		e.db.member(envGroup, "admin1").RoleLevel = 99
		requireEnvCode(t, codeNoPermission, envKick("member1")(e, "admin1"))
		e.requireUntouched()
	})
}

func TestQuitGroup_RemovesAndNotifies(t *testing.T) {
	for _, tt := range []struct{ name, op, userID, quits string }{
		{"user id left out", "member1", "", "member1"},
		{"own user id", "admin1", "admin1", "admin1"},
		{"app admin for a member", envAdmin, "member1", "member1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			_, err := e.s.QuitGroup(asUser(tt.op), &pbgroup.QuitGroupReq{GroupID: envGroup, UserID: tt.userID})
			require.NoError(t, err)
			require.Nil(t, e.db.member(envGroup, tt.quits))
			require.Equal(t, map[string]int64{tt.quits: 100}, e.conv.maxSeqs)
			var tips sdkws.MemberQuitTips
			n := e.notice(constant.MemberQuitNotification, &tips)
			require.Equal(t, envGroup, n.RecvID)
			require.Equal(t, tt.quits, tips.QuitUser.UserID)
			require.Equal(t, "nick-"+tt.quits, tips.QuitUser.Nickname)
			require.EqualValues(t, 4, tips.Group.MemberCount)
		})
	}
}

func TestQuitGroup_AppAdminCannotRemoveTheOwner(t *testing.T) {
	e := newGroupEnv(t)
	_, err := e.s.QuitGroup(asUser(envAdmin), &pbgroup.QuitGroupReq{GroupID: envGroup, UserID: "owner"})
	requireEnvCode(t, codeNoPermission, err)
	e.requireUntouched()
}

// The last visible seq is stored before the member is removed. Afterwards the call could not be repeated, and messages
// sent after he left would stay readable for him.
func TestLeavingGroup_FailureCanBeRetried(t *testing.T) {
	for _, tt := range []struct {
		name  string
		leave func(e *groupEnv) error
	}{
		{"kick", func(e *groupEnv) error { return envKick("member1")(e, "owner") }},
		{"quit", func(e *groupEnv) error {
			_, err := e.s.QuitGroup(asUser("member1"), &pbgroup.QuitGroupReq{GroupID: envGroup})
			return err
		}},
	} {
		for name, breakIt := range map[string]func(e *groupEnv, err error){
			"max seq":       func(e *groupEnv, err error) { e.conv.maxSeqErr = err },
			"current seq":   func(e *groupEnv, err error) { e.msg.maxSeqErr = err },
			"remove member": func(e *groupEnv, err error) { e.db.fail["DeleteGroupMember"] = err },
		} {
			t.Run(tt.name+"/"+name, func(t *testing.T) {
				e := newGroupEnv(t)
				breakIt(e, errEnvDown)
				require.ErrorIs(t, tt.leave(e), errEnvDown)
				require.NotNil(t, e.db.member(envGroup, "member1"))
				e.requireUntouched()
				breakIt(e, nil)
				require.NoError(t, tt.leave(e))
				require.Nil(t, e.db.member(envGroup, "member1"))
				require.Equal(t, map[string]int64{"member1": 100}, e.conv.maxSeqs)
			})
		}
	}
}

func TestDismissGroup(t *testing.T) {
	for name, op := range map[string]string{"owner": "owner", "app admin": envAdmin} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			_, err := e.s.DismissGroup(asUser(op), &pbgroup.DismissGroupReq{GroupID: envGroup})
			require.NoError(t, err)
			require.EqualValues(t, constant.GroupStatusDismissed, e.db.group(envGroup).Status)
			require.Len(t, e.db.userIDs(envGroup), 5) // members stay to keep the history
			var tips sdkws.GroupDismissedTips
			n := e.notice(constant.GroupDismissedNotification, &tips)
			require.Equal(t, envGroup, n.RecvID)
			require.EqualValues(t, constant.GroupStatusDismissed, tips.Group.Status)
			require.EqualValues(t, 5, tips.Group.MemberCount)
			if op == "owner" {
				require.Equal(t, "nick-owner", tips.OpUser.Nickname)
				require.EqualValues(t, constant.GroupOwner, tips.OpUser.RoleLevel)
			}
		})
	}
}

func TestDismissGroup_Twice(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).Status = constant.GroupStatusDismissed
	_, err := e.s.DismissGroup(asUser("owner"), &pbgroup.DismissGroupReq{GroupID: envGroup})
	requireEnvCode(t, codeDismissed, err)
	e.requireUntouched()
}

func TestDismissGroup_DeletingMembers(t *testing.T) {
	for name, status := range map[string]int32{"active group": constant.GroupOk, "dismissed before": constant.GroupStatusDismissed} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).Status = status
			_, err := e.s.DismissGroup(asUser("owner"), &pbgroup.DismissGroupReq{GroupID: envGroup, DeleteMember: true})
			require.NoError(t, err)
			require.EqualValues(t, constant.GroupStatusDismissed, e.db.group(envGroup).Status)
			require.Empty(t, e.db.userIDs(envGroup))
			require.Empty(t, e.notices()) // nobody is left in the group to read it
		})
	}
}

func TestDismissGroup_UnknownGroup(t *testing.T) {
	e := newGroupEnv(t)
	_, err := e.s.DismissGroup(asUser(envAdmin), &pbgroup.DismissGroupReq{GroupID: "nope"})
	requireEnvCode(t, codeNotFound, err)
	e.requireUntouched()
}

func TestTransferGroupOwner(t *testing.T) {
	for _, tt := range []struct {
		name, op, newOwner string
		oldOwnerRole       int32 // the old owner gets the former role of the new one
	}{
		{"to a member", "owner", "member1", constant.GroupOrdinaryUsers},
		{"to an admin", "owner", "admin1", constant.GroupAdmin},
		{"by the app admin", envAdmin, "member1", constant.GroupOrdinaryUsers},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			_, err := e.s.TransferGroupOwner(asUser(tt.op), &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "owner", NewOwnerUserID: tt.newOwner})
			require.NoError(t, err)
			require.EqualValues(t, constant.GroupOwner, e.role(tt.newOwner))
			require.Equal(t, tt.oldOwnerRole, e.role("owner"))
			var tips sdkws.GroupOwnerTransferredTips
			n := e.notice(constant.GroupOwnerTransferredNotification, &tips)
			require.Equal(t, envGroup, n.RecvID)
			require.Equal(t, tt.op, tips.OpUser.UserID)
			require.Equal(t, tt.newOwner, tips.NewGroupOwner.UserID)
			require.EqualValues(t, constant.GroupOwner, tips.NewGroupOwner.RoleLevel)
			require.Equal(t, "owner", tips.OldGroupOwnerInfo.UserID)
			require.Equal(t, tt.newOwner, tips.Group.OwnerUserID)
		})
	}
}

func TestTransferGroupOwner_UnmutesTheNewOwner(t *testing.T) {
	e := newGroupEnv(t)
	e.db.member(envGroup, "member1").MuteEndTime = time.Now().Add(time.Hour)
	_, err := e.s.TransferGroupOwner(asUser("owner"), &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "owner", NewOwnerUserID: "member1"})
	require.NoError(t, err)
	require.Zero(t, e.db.member(envGroup, "member1").MuteEndTime.Unix())
	require.EqualValues(t, constant.GroupOwner, e.role("member1"))
	require.Equal(t, []int32{constant.GroupMemberCancelMutedNotification, constant.GroupOwnerTransferredNotification}, noticeTypes(e.notices()))
}

func TestTransferGroupOwner_RejectsInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name, op, group, from, to string
		status                    int32
		code                      int
	}{
		{"to self", "owner", envGroup, "owner", "owner", 0, codeArgs},
		{"new owner is not a member", "owner", envGroup, "owner", "stranger1", 0, codeArgs},
		{"old owner is not a member", envAdmin, envGroup, "stranger1", "member1", 0, codeArgs},
		{"admin claims to be the old owner", "admin1", envGroup, "admin1", "member1", 0, codeNoPermission},
		{"dismissed group", "owner", envGroup, "owner", "member1", constant.GroupStatusDismissed, codeDismissed},
		{"unknown group", "owner", "nope", "owner", "member1", 0, codeNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).Status = tt.status
			_, err := e.s.TransferGroupOwner(asUser(tt.op), &pbgroup.TransferGroupOwnerReq{GroupID: tt.group, OldOwnerUserID: tt.from, NewOwnerUserID: tt.to})
			requireEnvCode(t, tt.code, err)
			e.requireUntouched()
		})
	}
}

// KNOWN ISSUE, current behavior. For an app admin nobody checks that OldOwnerUserID is the owner. With a wrong user the
// group ends up with two owners. It should answer ErrArgs.
func TestKnownIssue_TransferFromNonOwnerMakesTwoOwners(t *testing.T) {
	e := newGroupEnv(t)
	_, err := e.s.TransferGroupOwner(asUser(envAdmin), &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "admin1", NewOwnerUserID: "member1"})
	require.NoError(t, err)
	owners, err := e.db.GetGroupRoleLevelMemberIDs(context.Background(), envGroup, constant.GroupOwner)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"owner", "member1"}, owners)
}

func TestMuteGroupMember_SetsEndTime(t *testing.T) {
	for name, seconds := range map[string]uint32{"one second": 1, "a day": 86400, "maximum": math.MaxUint32} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			before := time.Now()
			_, err := e.s.MuteGroupMember(asUser("admin1"), &pbgroup.MuteGroupMemberReq{GroupID: envGroup, UserID: "member1", MutedSeconds: seconds})
			require.NoError(t, err)
			end := e.db.member(envGroup, "member1").MuteEndTime
			require.WithinRange(t, end, before.Add(time.Duration(seconds)*time.Second), time.Now().Add(time.Duration(seconds)*time.Second))
			var tips sdkws.GroupMemberMutedTips
			n := e.notice(constant.GroupMemberMutedNotification, &tips)
			require.Equal(t, envGroup, n.RecvID)
			require.Equal(t, seconds, tips.MutedSeconds)
			require.Equal(t, "admin1", tips.OpUser.UserID)
			require.Equal(t, "member1", tips.MutedUser.UserID)
			require.Equal(t, end.UnixMilli(), tips.MutedUser.MuteEndTime)
		})
	}
}

func TestCancelMuteGroupMember(t *testing.T) {
	for name, end := range map[string]time.Time{"muted": time.Now().Add(time.Hour), "not muted": time.UnixMilli(0)} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.member(envGroup, "member1").MuteEndTime = end
			require.NoError(t, envUnmute("member1")(e, "admin1"))
			require.Zero(t, e.db.member(envGroup, "member1").MuteEndTime.Unix())
			var tips sdkws.GroupMemberCancelMutedTips
			e.notice(constant.GroupMemberCancelMutedNotification, &tips)
			require.Equal(t, "admin1", tips.OpUser.UserID)
			require.Equal(t, "member1", tips.MutedUser.UserID)
			require.Zero(t, tips.MutedUser.MuteEndTime)
		})
	}
}

func TestMuteGroupMember_TargetIsNotAMember(t *testing.T) {
	for name, call := range map[string]func(e *groupEnv, op string) error{"mute": envMute("stranger1"), "unmute": envUnmute("stranger1")} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			requireEnvCode(t, codeNotFound, call(e, "owner"))
			e.requireUntouched()
		})
	}
}

func TestMuteGroup_ChangesStatusAndNotifies(t *testing.T) {
	e := newGroupEnv(t)
	_, err := e.s.MuteGroup(asUser("admin1"), &pbgroup.MuteGroupReq{GroupID: envGroup})
	require.NoError(t, err)
	require.EqualValues(t, constant.GroupStatusMuted, e.db.group(envGroup).Status)
	var muted sdkws.GroupMutedTips
	require.Equal(t, envGroup, e.notice(constant.GroupMutedNotification, &muted).RecvID)
	require.EqualValues(t, constant.GroupStatusMuted, muted.Group.Status)
	require.Equal(t, "admin1", muted.OpUser.UserID)

	_, err = e.s.CancelMuteGroup(asUser(envAdmin), &pbgroup.CancelMuteGroupReq{GroupID: envGroup})
	require.NoError(t, err)
	require.EqualValues(t, constant.GroupOk, e.db.group(envGroup).Status)
	var unmuted sdkws.GroupCancelMutedTips
	require.Equal(t, envGroup, e.notice(constant.GroupCancelMutedNotification, &unmuted).RecvID)
	require.EqualValues(t, constant.GroupOk, unmuted.Group.Status)
	require.Equal(t, envAdmin, unmuted.OpUser.UserID)
}

func TestMuteGroup_UnknownGroup(t *testing.T) {
	e := newGroupEnv(t)
	_, err := e.s.MuteGroup(asUser(envAdmin), &pbgroup.MuteGroupReq{GroupID: "nope"})
	requireEnvCode(t, codeNotFound, err)
	_, err = e.s.CancelMuteGroup(asUser(envAdmin), &pbgroup.CancelMuteGroupReq{GroupID: "nope"})
	requireEnvCode(t, codeNotFound, err)
	e.requireUntouched()
}

// KNOWN ISSUE, current behavior. Muting and unmuting overwrite the status of a dismissed group, so a group admin can
// bring back a group which only the owner may dismiss: messages are only refused while the status is "dismissed".
// Both should answer ErrDismissedAlready.
func TestKnownIssue_MuteRevivesDismissedGroup(t *testing.T) {
	for _, tt := range []struct {
		name   string
		call   func(e *groupEnv) error
		status int32
	}{
		{"mute", func(e *groupEnv) error {
			_, err := e.s.MuteGroup(asUser("admin1"), &pbgroup.MuteGroupReq{GroupID: envGroup})
			return err
		}, constant.GroupStatusMuted},
		{"unmute", func(e *groupEnv) error {
			_, err := e.s.CancelMuteGroup(asUser("admin1"), &pbgroup.CancelMuteGroupReq{GroupID: envGroup})
			return err
		}, constant.GroupOk},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).Status = constant.GroupStatusDismissed
			require.NoError(t, tt.call(e))
			require.Equal(t, tt.status, e.db.group(envGroup).Status)
		})
	}
}

// Both variants of "set group info" are driven through the same table. A nil field is left out of the request.
type envInfoChange struct {
	name, announcement, introduction, face, ex *string
	verify, look, friend                       *int32
}

func envPtr[T any](v T) *T { return &v }

func (c envInfoChange) apply(e *groupEnv, op, variant string) error {
	str := func(s *string) *wrapperspb.StringValue {
		if s == nil {
			return nil
		}
		return wrapperspb.String(*s)
	}
	num := func(n *int32) *wrapperspb.Int32Value {
		if n == nil {
			return nil
		}
		return wrapperspb.Int32(*n)
	}
	if variant == "ex" {
		_, err := e.s.SetGroupInfoEx(asUser(op), &pbgroup.SetGroupInfoExReq{GroupID: envGroup, GroupName: str(c.name), Notification: str(c.announcement),
			Introduction: str(c.introduction), FaceURL: str(c.face), Ex: str(c.ex), NeedVerification: num(c.verify), LookMemberInfo: num(c.look), ApplyMemberFriend: num(c.friend)})
		return err
	}
	deref := func(s *string) string { return str(s).GetValue() }
	_, err := e.s.SetGroupInfo(asUser(op), &pbgroup.SetGroupInfoReq{GroupInfoForSet: &sdkws.GroupInfoForSet{GroupID: envGroup, GroupName: deref(c.name),
		Notification: deref(c.announcement), Introduction: deref(c.introduction), FaceURL: deref(c.face), Ex: str(c.ex),
		NeedVerification: num(c.verify), LookMemberInfo: num(c.look), ApplyMemberFriend: num(c.friend)}})
	return err
}

func TestSetGroupInfo_ChangesOnlyTheGivenFields(t *testing.T) {
	const info, name, announcement = constant.GroupInfoSetNotification, constant.GroupInfoSetNameNotification, constant.GroupInfoSetAnnouncementNotification
	for _, tt := range []struct {
		name   string
		change envInfoChange
		want   func(g *model.Group)
		sent   []int32
	}{
		{"name", envInfoChange{name: envPtr("n")}, func(g *model.Group) { g.GroupName = "n" }, []int32{name}},
		{"announcement", envInfoChange{announcement: envPtr("a")}, func(g *model.Group) { g.Notification, g.NotificationUserID = "a", "admin1" }, []int32{announcement}},
		{"introduction", envInfoChange{introduction: envPtr("i")}, func(g *model.Group) { g.Introduction = "i" }, []int32{info}},
		{"face", envInfoChange{face: envPtr("f")}, func(g *model.Group) { g.FaceURL = "f" }, []int32{info}},
		{"ex", envInfoChange{ex: envPtr("x")}, func(g *model.Group) { g.Ex = "x" }, []int32{info}},
		{"ex cleared", envInfoChange{ex: envPtr("")}, func(g *model.Group) { g.Ex = "" }, []int32{info}},
		{"verification", envInfoChange{verify: envPtr[int32](constant.Directly)}, func(g *model.Group) { g.NeedVerification = constant.Directly }, []int32{info}},
		{"verification back to 0", envInfoChange{verify: envPtr[int32](0)}, func(g *model.Group) { g.NeedVerification = 0 }, []int32{info}},
		{"look member info", envInfoChange{look: envPtr[int32](1)}, func(g *model.Group) { g.LookMemberInfo = 1 }, []int32{info}},
		{"apply member friend", envInfoChange{friend: envPtr[int32](1)}, func(g *model.Group) { g.ApplyMemberFriend = 1 }, []int32{info}},
		{"announcement, name and face", envInfoChange{name: envPtr("n"), announcement: envPtr("a"), face: envPtr("f")}, func(g *model.Group) {
			g.GroupName, g.Notification, g.NotificationUserID, g.FaceURL = "n", "a", "admin1", "f"
		}, []int32{announcement, name, info}},
	} {
		for _, variant := range []string{"plain", "ex"} {
			t.Run(tt.name+"/"+variant, func(t *testing.T) {
				e := newGroupEnv(t)
				e.db.group(envGroup).NeedVerification = constant.AllNeedVerification
				want := *e.db.group(envGroup)
				tt.want(&want)
				start := time.Now()
				require.NoError(t, tt.change.apply(e, "admin1", variant))
				got := *e.db.group(envGroup)
				if tt.change.announcement != nil {
					require.False(t, got.NotificationUpdateTime.Before(start))
					require.ElementsMatch(t, e.db.userIDs(envGroup), e.conv.marked) // everybody gets the announcement mark
				} else {
					require.Empty(t, e.conv.marked)
				}
				got.NotificationUpdateTime = want.NotificationUpdateTime
				require.Equal(t, want, got)
				sent := e.notices()
				require.Equal(t, tt.sent, noticeTypes(sent))
				for _, n := range sent {
					require.Equal(t, envGroup, n.RecvID)
					var tips sdkws.GroupInfoSetTips
					n.decode(t, &tips)
					require.Equal(t, want.GroupName, tips.Group.GroupName)
					require.Equal(t, "owner", tips.Group.OwnerUserID)
					require.EqualValues(t, 5, tips.Group.MemberCount)
					require.Equal(t, "admin1", tips.OpUser.UserID)
				}
			})
		}
	}
}

func TestSetGroupInfo_NothingToChange(t *testing.T) {
	for _, variant := range []string{"plain", "ex"} {
		t.Run(variant, func(t *testing.T) {
			e := newGroupEnv(t)
			require.NoError(t, envInfoChange{}.apply(e, "owner", variant))
			e.requireUntouched()
		})
	}
}

// Only the ex variant can tell an empty text from a missing one.
func TestSetGroupInfoEx_ClearsTexts(t *testing.T) {
	for name, text := range map[string]string{"empty": "", "only spaces": " \n\t "} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			g := e.db.group(envGroup)
			g.Notification, g.Introduction, g.FaceURL = "old", "old", "old"
			require.NoError(t, envInfoChange{announcement: &text, introduction: envPtr(""), face: envPtr("")}.apply(e, "owner", "ex"))
			require.Empty(t, g.Notification)
			require.Empty(t, g.Introduction)
			require.Empty(t, g.FaceURL)
			require.Empty(t, e.conv.marked) // there is nothing to read
			sent := e.notices()
			require.Equal(t, []int32{constant.GroupInfoSetAnnouncementNotification, constant.GroupInfoSetNotification}, noticeTypes(sent))
			require.False(t, sent[0].Data.Options[constant.IsSendMsg])
		})
	}
}

func TestSetGroupInfo_RejectsUnavailableGroup(t *testing.T) {
	for _, variant := range []string{"plain", "ex"} {
		t.Run(variant+"/dismissed", func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).Status = constant.GroupStatusDismissed
			requireEnvCode(t, codeDismissed, envInfoChange{name: envPtr("n")}.apply(e, "owner", variant))
			e.requireUntouched()
		})
		t.Run(variant+"/unknown", func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.groups = nil
			requireEnvCode(t, codeNotFound, envInfoChange{name: envPtr("n")}.apply(e, envAdmin, variant))
			e.requireUntouched()
		})
	}
}

func TestSetGroupInfo_MemberListFailsAfterUpdate(t *testing.T) {
	for _, variant := range []string{"plain", "ex"} {
		t.Run(variant, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.fail["FindGroupMemberUserID"] = errEnvDown
			require.ErrorIs(t, envInfoChange{name: envPtr("n"), announcement: envPtr("a")}.apply(e, "owner", variant), errEnvDown)
			// The change is stored. Members hear about the name, but not about an announcement they are not marked for.
			require.Equal(t, []int32{constant.GroupInfoSetNameNotification}, noticeTypes(e.notices()))
		})
	}
}

// KNOWN ISSUE, current behavior. A blank group name is detected, but the error is dropped because the returned map is
// empty. The caller is told that everything worked although none of his changes were stored. It should answer ErrArgs.
func TestKnownIssue_SetGroupInfoExBlankNameReportsSuccess(t *testing.T) {
	for name, text := range map[string]string{"empty": "", "spaces": "  "} {
		t.Run(name, func(t *testing.T) {
			_, _, _, _, err := UpdateGroupInfoExMap(context.Background(), &pbgroup.SetGroupInfoExReq{GroupName: wrapperspb.String(text)})
			requireEnvCode(t, codeArgs, err)

			e := newGroupEnv(t)
			require.NoError(t, envInfoChange{name: &text, introduction: envPtr("i")}.apply(e, "owner", "ex"))
			require.Empty(t, e.db.group(envGroup).Introduction)
			e.requireUntouched()
		})
	}
}

func TestSetGroupMemberInfo_ChangesAndNotifies(t *testing.T) {
	const member, admin, info = constant.GroupMemberSetToOrdinaryUserNotification, constant.GroupMemberSetToAdminNotification, constant.GroupMemberInfoSetNotification
	for _, tt := range []struct {
		name, op, target string
		change           *pbgroup.SetGroupMemberInfo
		want             func(m *model.GroupMember)
		sent             []int32
	}{
		{"nickname", "owner", "member1", &pbgroup.SetGroupMemberInfo{Nickname: wrapperspb.String("n")}, func(m *model.GroupMember) { m.Nickname = "n" }, []int32{info}},
		{"nickname cleared", "owner", "member1", &pbgroup.SetGroupMemberInfo{Nickname: wrapperspb.String("")}, func(m *model.GroupMember) { m.Nickname = "" }, []int32{info}},
		{"face", "owner", "member1", &pbgroup.SetGroupMemberInfo{FaceURL: wrapperspb.String("f")}, func(m *model.GroupMember) { m.FaceURL = "f" }, []int32{info}},
		{"ex", "owner", "member1", &pbgroup.SetGroupMemberInfo{Ex: wrapperspb.String("x")}, func(m *model.GroupMember) { m.Ex = "x" }, []int32{info}},
		{"to admin", "owner", "member1", &pbgroup.SetGroupMemberInfo{RoleLevel: wrapperspb.Int32(constant.GroupAdmin)}, func(m *model.GroupMember) { m.RoleLevel = constant.GroupAdmin }, []int32{admin}},
		{"to member", envAdmin, "admin1", &pbgroup.SetGroupMemberInfo{RoleLevel: wrapperspb.Int32(constant.GroupOrdinaryUsers)}, func(m *model.GroupMember) { m.RoleLevel = constant.GroupOrdinaryUsers }, []int32{member}},
		{"role and nickname", "owner", "member1", &pbgroup.SetGroupMemberInfo{RoleLevel: wrapperspb.Int32(constant.GroupAdmin), Nickname: wrapperspb.String("n")},
			func(m *model.GroupMember) { m.RoleLevel, m.Nickname = constant.GroupAdmin, "n" }, []int32{admin, info}},
		{"member changes himself", "member1", "member1", &pbgroup.SetGroupMemberInfo{Nickname: wrapperspb.String("n")}, func(m *model.GroupMember) { m.Nickname = "n" }, []int32{info}},
		{"admin steps down", "admin1", "admin1", &pbgroup.SetGroupMemberInfo{RoleLevel: wrapperspb.Int32(constant.GroupOrdinaryUsers)}, func(m *model.GroupMember) { m.RoleLevel = constant.GroupOrdinaryUsers }, []int32{member}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			m := e.db.member(envGroup, tt.target)
			m.Nickname, m.FaceURL = "old", "old"
			want := *m
			tt.want(&want)
			tt.change.GroupID, tt.change.UserID = envGroup, tt.target
			require.NoError(t, envSetMember(e, tt.op, tt.change))
			require.Equal(t, want, *m)
			sent := e.notices()
			require.Equal(t, tt.sent, noticeTypes(sent))
			for _, n := range sent {
				require.Equal(t, envGroup, n.RecvID)
				var tips sdkws.GroupMemberInfoSetTips
				n.decode(t, &tips)
				require.Equal(t, tt.op, tips.OpUser.UserID)
				require.Equal(t, tt.target, tips.ChangedUser.UserID)
				require.Equal(t, want.RoleLevel, tips.ChangedUser.RoleLevel)
			}
		})
	}
}

func TestSetGroupMemberInfo_SeveralMembersAndGroups(t *testing.T) {
	e := newGroupEnv(t)
	e.addGroup("g2", map[string]int32{"owner": constant.GroupOwner, "member1": constant.GroupOrdinaryUsers})
	require.NoError(t, envSetMember(e, "owner", envNickname(envGroup, "member1"), envNickname(envGroup, "owner"), envNickname("g2", "member1")))
	require.Equal(t, "renamed", e.db.member(envGroup, "member1").Nickname)
	require.Equal(t, "renamed", e.db.member(envGroup, "owner").Nickname)
	require.Equal(t, "renamed", e.db.member("g2", "member1").Nickname)
	require.Empty(t, e.db.member(envGroup, "member2").Nickname)
	require.Equal(t, []string{envGroup, envGroup, "g2"}, noticeReceivers(e.notices(), constant.GroupMemberInfoSetNotification))
}

func TestSetGroupMemberInfo_RejectsInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name    string
		op      string
		members []*pbgroup.SetGroupMemberInfo
		code    int
	}{
		{"no members", "owner", nil, codeArgs},
		{"not logged in", "", []*pbgroup.SetGroupMemberInfo{envNickname(envGroup, "member1")}, codeNoPermission},
		{"role 0", "owner", []*pbgroup.SetGroupMemberInfo{envRole(envGroup, "member1", 0)}, codeArgs},
		{"role between member and admin", "owner", []*pbgroup.SetGroupMemberInfo{envRole(envGroup, "member1", 40)}, codeArgs},
		{"member repeated", "owner", []*pbgroup.SetGroupMemberInfo{envNickname(envGroup, "member1"), envRole(envGroup, "member1", constant.GroupAdmin)}, codeArgs},
		{"target is not a member", "owner", []*pbgroup.SetGroupMemberInfo{envNickname(envGroup, "stranger1")}, codeArgs},
		{"two targets are not members", "owner", []*pbgroup.SetGroupMemberInfo{envNickname(envGroup, "stranger1"), envNickname(envGroup, "stranger2")}, codeArgs},
		{"app admin, target is not a member", envAdmin, []*pbgroup.SetGroupMemberInfo{envNickname(envGroup, "stranger1")}, codeArgs},
		{"unknown group", "owner", []*pbgroup.SetGroupMemberInfo{envNickname("nope", "member1")}, codeArgs},
		{"member makes himself admin", "member1", []*pbgroup.SetGroupMemberInfo{envRole(envGroup, "member1", constant.GroupAdmin)}, codeNoPermission},
		{"owner steps down", "owner", []*pbgroup.SetGroupMemberInfo{envRole(envGroup, "owner", constant.GroupAdmin)}, codeArgs},
		{"one of two is not allowed", "admin1", []*pbgroup.SetGroupMemberInfo{envNickname(envGroup, "member1"), envNickname(envGroup, "admin2")}, codeNoPermission},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			requireEnvCode(t, tt.code, envSetMember(e, tt.op, tt.members...))
			e.requireUntouched()
		})
	}
}

// Someone whose role is unknown can only change members below him.
func TestSetGroupMemberInfo_OperatorWithUnknownRole(t *testing.T) {
	e := newGroupEnv(t)
	e.db.member(envGroup, "admin1").RoleLevel = 50
	requireEnvCode(t, codeNoPermission, envSetMember(e, "admin1", envNickname(envGroup, "admin2")))
	e.requireUntouched()
}

// A group without owner can not be changed or dismissed any more. TransferGroupOwner is the way to replace him.
func TestSetGroupMemberInfo_AppAdminCannotDemoteTheOwner(t *testing.T) {
	for name, joined := range map[string]bool{"app admin outside the group": false, "app admin in the group": true} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			if joined {
				e.db.members = append(e.db.members, &model.GroupMember{GroupID: envGroup, UserID: envAdmin, RoleLevel: constant.GroupOrdinaryUsers})
			}
			for _, role := range []int32{constant.GroupOrdinaryUsers, constant.GroupAdmin} {
				requireEnvCode(t, codeArgs, envSetMember(e, envAdmin, envRole(envGroup, "member1", constant.GroupAdmin), envRole(envGroup, "owner", role)))
			}
			require.EqualValues(t, constant.GroupOwner, e.role("owner"))
			require.EqualValues(t, constant.GroupOrdinaryUsers, e.role("member1"))
			e.requireUntouched()

			require.NoError(t, envSetMember(e, envAdmin, envNickname(envGroup, "owner"), envRole(envGroup, "admin1", constant.GroupOrdinaryUsers)))
			require.NotEmpty(t, e.db.member(envGroup, "owner").Nickname)
			require.EqualValues(t, constant.GroupOrdinaryUsers, e.role("admin1"))
		})
	}
}

// A failed lookup or write must be reported, and nobody may be told about a change that did not happen.
func TestGroupWrites_DependencyFails(t *testing.T) {
	kick, quit := envKick("member1"), func(e *groupEnv, _ string) error {
		_, err := e.s.QuitGroup(asUser("member1"), &pbgroup.QuitGroupReq{GroupID: envGroup})
		return err
	}
	dismiss := func(e *groupEnv, op string) error {
		_, err := e.s.DismissGroup(asUser(op), &pbgroup.DismissGroupReq{GroupID: envGroup})
		return err
	}
	transfer := func(e *groupEnv, op string) error {
		_, err := e.s.TransferGroupOwner(asUser(op), &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "owner", NewOwnerUserID: "member1"})
		return err
	}
	muteGroup := func(e *groupEnv, op string) error {
		_, err := e.s.MuteGroup(asUser(op), &pbgroup.MuteGroupReq{GroupID: envGroup})
		return err
	}
	unmuteGroup := func(e *groupEnv, op string) error {
		_, err := e.s.CancelMuteGroup(asUser(op), &pbgroup.CancelMuteGroupReq{GroupID: envGroup})
		return err
	}
	setInfo := func(variant string) func(e *groupEnv, op string) error {
		return func(e *groupEnv, op string) error { return envInfoChange{name: envPtr("n")}.apply(e, op, variant) }
	}
	for _, tt := range []struct {
		name  string
		call  func(e *groupEnv, op string) error
		fails []string
	}{
		{"kick", kick, []string{"TakeGroup", "TakeGroupOwner", "FindGroupMembers", "GetGroupRoleLevelMemberIDs", "DeleteGroupMember", "users"}},
		{"quit", quit, []string{"TakeGroupMember", "DeleteGroupMember", "users"}},
		{"dismiss", dismiss, []string{"TakeGroupOwner", "TakeGroup", "DismissGroup", "users"}},
		{"transfer", transfer, []string{"TakeGroup", "FindGroupMembers", "TransferGroupOwner", "users"}},
		{"mute member", envMute("member1"), []string{"TakeGroupMember", "UpdateGroupMember", "users"}},
		{"unmute member", envUnmute("member1"), []string{"TakeGroupMember", "UpdateGroupMember", "users"}},
		{"mute group", muteGroup, []string{"FindGroupMembers", "UpdateGroup"}},
		{"unmute group", unmuteGroup, []string{"FindGroupMembers", "UpdateGroup"}},
		{"set info", setInfo("plain"), []string{"TakeGroupMember", "TakeGroup", "FindGroupMemberNum", "TakeGroupOwner", "UpdateGroup", "users"}},
		{"set info ex", setInfo("ex"), []string{"TakeGroupMember", "TakeGroup", "FindGroupMemberNum", "TakeGroupOwner", "UpdateGroup", "users"}},
		{"set member", envRename("member1"), []string{"FindGroupMembers", "UpdateGroupMembers"}},
	} {
		for _, dependency := range tt.fails {
			t.Run(tt.name+"/"+dependency, func(t *testing.T) {
				e := newGroupEnv(t)
				// An error without code must not be mistaken for "not found".
				failure := errs.New("connection lost").Wrap()
				if dependency == "users" {
					e.users.err = failure
				} else {
					e.db.fail[dependency] = failure
				}
				require.ErrorIs(t, tt.call(e, "owner"), failure)
				e.requireUntouched()
			})
		}
	}
}
