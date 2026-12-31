package group

import (
	"testing"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

// Every write operation is tried by the owner, a group admin, an ordinary member, a user outside the group and the
// app administrator. A rejected operation must leave no trace.
func TestGroupWritePermissionMatrix(t *testing.T) {
	const denied, notFound, badArgs = codeNoPermission, codeNotFound, codeArgs
	operators := []string{"owner", "admin1", "member1", "stranger1", envAdmin}

	for _, tt := range []struct {
		name  string
		codes [5]int // expected error code for each operator, 0 is success
		call  func(e *groupEnv, op string) error
	}{
		{"invite", [5]int{0, 0, 0, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.InviteUserToGroup(asUser(op), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger2"}})
			return err
		}},
		{"kick member", [5]int{0, 0, denied, denied, 0}, envKick("member2")},
		{"kick admin", [5]int{0, denied, denied, denied, 0}, envKick("admin2")},
		{"kick owner", [5]int{badArgs, badArgs, badArgs, badArgs, badArgs}, envKick("owner")},
		{"dismiss", [5]int{0, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.DismissGroup(asUser(op), &pbgroup.DismissGroupReq{GroupID: envGroup})
			return err
		}},
		{"transfer owner", [5]int{0, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.TransferGroupOwner(asUser(op), &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "owner", NewOwnerUserID: "member2"})
			return err
		}},
		{"mute member", [5]int{0, 0, denied, notFound, 0}, envMute("member2")},
		{"mute admin", [5]int{0, denied, denied, notFound, 0}, envMute("admin2")},
		{"mute owner", [5]int{denied, denied, denied, notFound, 0}, envMute("owner")},
		{"unmute member", [5]int{0, 0, denied, notFound, 0}, envUnmute("member2")},
		{"unmute admin", [5]int{0, denied, denied, notFound, 0}, envUnmute("admin2")},
		{"unmute owner", [5]int{denied, denied, denied, notFound, 0}, envUnmute("owner")},
		{"mute group", [5]int{0, 0, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.MuteGroup(asUser(op), &pbgroup.MuteGroupReq{GroupID: envGroup})
			return err
		}},
		{"unmute group", [5]int{0, 0, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.CancelMuteGroup(asUser(op), &pbgroup.CancelMuteGroupReq{GroupID: envGroup})
			return err
		}},
		{"set group info", [5]int{0, 0, denied, notFound, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.SetGroupInfo(asUser(op), &pbgroup.SetGroupInfoReq{GroupInfoForSet: &sdkws.GroupInfoForSet{GroupID: envGroup, GroupName: "new"}})
			return err
		}},
		{"set group info ex", [5]int{0, 0, denied, notFound, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.SetGroupInfoEx(asUser(op), &pbgroup.SetGroupInfoExReq{GroupID: envGroup, GroupName: wrapperspb.String("new")})
			return err
		}},
		{"rename member", [5]int{0, 0, denied, denied, 0}, envRename("member2")},
		{"rename admin", [5]int{0, denied, denied, denied, 0}, envRename("admin2")},
		{"rename owner", [5]int{0, denied, denied, denied, 0}, envRename("owner")},
		{"demote admin", [5]int{0, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			return envSetMember(e, op, envRole(envGroup, "admin2", constant.GroupOrdinaryUsers))
		}},
		{"make somebody owner", [5]int{denied, denied, denied, denied, denied}, func(e *groupEnv, op string) error {
			return envSetMember(e, op, envRole(envGroup, "member2", constant.GroupOwner))
		}},
		{"accept application", [5]int{0, 0, denied, notFound, 0}, envRespond(constant.GroupResponseAgree)},
		{"refuse application", [5]int{0, 0, denied, notFound, 0}, envRespond(constant.GroupResponseRefuse)},
		{"quit", [5]int{denied, 0, 0, notFound, notFound}, func(e *groupEnv, op string) error {
			_, err := e.s.QuitGroup(asUser(op), &pbgroup.QuitGroupReq{GroupID: envGroup})
			return err
		}},
		{"make somebody else quit", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.QuitGroup(asUser(op), &pbgroup.QuitGroupReq{GroupID: envGroup, UserID: "member2"})
			return err
		}},
		{"create a group owned by somebody else", [5]int{denied, denied, denied, denied, 0}, func(e *groupEnv, op string) error {
			_, err := e.s.CreateGroup(asUser(op), &pbgroup.CreateGroupReq{OwnerUserID: "stranger2", GroupInfo: &sdkws.GroupInfo{GroupType: constant.WorkingGroup}})
			return err
		}},
	} {
		for i, op := range operators {
			t.Run(tt.name+"/"+op, func(t *testing.T) {
				e := newGroupEnv(t)
				e.addRequest("stranger2", model.GroupRequest{})
				err := tt.call(e, op)
				if tt.codes[i] == 0 {
					require.NoError(t, err)
					require.Len(t, e.db.writes, 1)
					require.NotEmpty(t, e.notices())
					return
				}
				requireEnvCode(t, tt.codes[i], err)
				e.requireUntouched()
			})
		}
	}
}

func envKick(target string) func(e *groupEnv, op string) error {
	return func(e *groupEnv, op string) error {
		_, err := e.s.KickGroupMember(asUser(op), &pbgroup.KickGroupMemberReq{GroupID: envGroup, KickedUserIDs: []string{target}})
		return err
	}
}

func envMute(target string) func(e *groupEnv, op string) error {
	return func(e *groupEnv, op string) error {
		_, err := e.s.MuteGroupMember(asUser(op), &pbgroup.MuteGroupMemberReq{GroupID: envGroup, UserID: target, MutedSeconds: 60})
		return err
	}
}

func envUnmute(target string) func(e *groupEnv, op string) error {
	return func(e *groupEnv, op string) error {
		_, err := e.s.CancelMuteGroupMember(asUser(op), &pbgroup.CancelMuteGroupMemberReq{GroupID: envGroup, UserID: target})
		return err
	}
}

func envSetMember(e *groupEnv, op string, members ...*pbgroup.SetGroupMemberInfo) error {
	_, err := e.s.SetGroupMemberInfo(asUser(op), &pbgroup.SetGroupMemberInfoReq{Members: members})
	return err
}

func envRename(target string) func(e *groupEnv, op string) error {
	return func(e *groupEnv, op string) error { return envSetMember(e, op, envNickname(envGroup, target)) }
}

func envRespond(result int32) func(e *groupEnv, op string) error {
	return func(e *groupEnv, op string) error {
		_, err := e.s.GroupApplicationResponse(asUser(op), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger2", HandleResult: result})
		return err
	}
}

func TestCheckGroupAdmin(t *testing.T) {
	for op, code := range map[string]int{"owner": 0, "admin1": 0, "member1": codeNoPermission, "stranger1": codeNoPermission, envAdmin: 0} {
		t.Run(op, func(t *testing.T) {
			err := newGroupEnv(t).s.CheckGroupAdmin(asUser(op), envGroup)
			if code == 0 {
				require.NoError(t, err)
				return
			}
			requireEnvCode(t, code, err)
		})
	}
	t.Run("database error", func(t *testing.T) {
		e := newGroupEnv(t)
		e.db.fail["FindGroupMembers"] = errEnvDown
		require.ErrorIs(t, e.s.CheckGroupAdmin(asUser("owner"), envGroup), errEnvDown)
	})
}

func TestIsNotFound(t *testing.T) {
	s := &groupServer{}
	require.True(t, s.IsNotFound(errs.ErrRecordNotFound.WrapMsg("x")))
	require.False(t, s.IsNotFound(errs.ErrNoPermission.WrapMsg("x")))
}

func envRole(groupID, userID string, role int32) *pbgroup.SetGroupMemberInfo {
	return &pbgroup.SetGroupMemberInfo{GroupID: groupID, UserID: userID, RoleLevel: wrapperspb.Int32(role)}
}

func envNickname(groupID, userID string) *pbgroup.SetGroupMemberInfo {
	return &pbgroup.SetGroupMemberInfo{GroupID: groupID, UserID: userID, Nickname: wrapperspb.String("renamed")}
}
