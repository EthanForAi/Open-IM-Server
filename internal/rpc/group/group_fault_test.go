package group

import (
	"slices"
	"testing"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

type envWriteOp struct {
	name string
	call func(e *groupEnv) error
}

// envWriteOps has every write operation once, made by somebody who is allowed to do it.
func envWriteOps() []envWriteOp {
	return []envWriteOp{
		{"invite", envInvite},
		{"apply", envApply},
		{"join directly", envJoinDirectly},
		{"accept", envAccept},
		{"refuse", func(e *groupEnv) error {
			e.addRequest("stranger2", model.GroupRequest{})
			return envRespond(constant.GroupResponseRefuse)(e, "owner")
		}},
		{"kick", func(e *groupEnv) error { return envKick("member1")(e, "owner") }},
		{"quit", func(e *groupEnv) error {
			_, err := e.s.QuitGroup(asUser("member1"), &pbgroup.QuitGroupReq{GroupID: envGroup})
			return err
		}},
		{"dismiss", func(e *groupEnv) error {
			_, err := e.s.DismissGroup(asUser("owner"), &pbgroup.DismissGroupReq{GroupID: envGroup})
			return err
		}},
		{"transfer", func(e *groupEnv) error {
			_, err := e.s.TransferGroupOwner(asUser("owner"), &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "owner", NewOwnerUserID: "member1"})
			return err
		}},
		{"mute member", func(e *groupEnv) error { return envMute("member1")(e, "owner") }},
		{"unmute member", func(e *groupEnv) error { return envUnmute("member1")(e, "owner") }},
		{"mute group", func(e *groupEnv) error {
			_, err := e.s.MuteGroup(asUser("owner"), &pbgroup.MuteGroupReq{GroupID: envGroup})
			return err
		}},
		{"unmute group", func(e *groupEnv) error {
			_, err := e.s.CancelMuteGroup(asUser("owner"), &pbgroup.CancelMuteGroupReq{GroupID: envGroup})
			return err
		}},
		{"set info", func(e *groupEnv) error {
			return envInfoChange{name: envPtr("n"), face: envPtr("f")}.apply(e, "owner", "plain")
		}},
		{"set info ex", func(e *groupEnv) error {
			return envInfoChange{name: envPtr("n"), face: envPtr("f")}.apply(e, "owner", "ex")
		}},
		{"rename member", func(e *groupEnv) error { return envRename("member1")(e, "owner") }},
		{"member to admin", func(e *groupEnv) error {
			return envSetMember(e, "owner", envRole(envGroup, "member1", constant.GroupAdmin))
		}},
		{"admin to member", func(e *groupEnv) error {
			return envSetMember(e, "owner", envRole(envGroup, "admin1", constant.GroupOrdinaryUsers))
		}},
	}
}

// envNotRepeatable lists where TestKnownIssue_ErrorAfterTheChangeCannotBeRetried is still true.
var envNotRepeatable = map[string][]string{
	"join directly": {"TakeGroup", "FindGroupMemberNum", "GetGroupRoleLevelMemberIDs", "FindGroupMembers"},
	"accept":        {"TakeGroup", "FindGroupMemberNum", "GetGroupRoleLevelMemberIDs", "FindGroupMembers"},
	"kick":          {"FindGroupMemberNum"},
	"dismiss":       {"FindGroupMemberNum", "FindGroupMemberUserID"},
}

// Every database call of every operation fails once. When the caller gets an error, either nothing was changed or
// sending the request again must finish the job. When he gets no error, the change must be stored.
func TestGroupWrites_EachDatabaseCallFails(t *testing.T) {
	for _, op := range envWriteOps() {
		t.Run(op.name, func(t *testing.T) {
			for call := 1; ; call++ {
				e := newGroupEnv(t)
				e.db.failCall = call
				err := op.call(e)
				if e.db.failed == "" {
					require.NoError(t, err)
					require.Greater(t, call, 3) // it really used the database
					break
				}
				switch {
				case err == nil:
					require.Len(t, e.db.writes, 1, "call %d, %s", call, e.db.failed)
				case len(e.db.writes) == 0:
					require.ErrorIs(t, err, errEnvDown)
					e.requireUntouched()
				case !slices.Contains(envNotRepeatable[op.name], e.db.failed):
					require.NoError(t, op.call(e), "retry after call %d, %s", call, e.db.failed)
				}
			}
		})
	}
}

// KNOWN ISSUE, current behavior. Data that is only needed for the notification is read after the change was stored, and
// its failure is returned to the caller. A retry is rejected because the change is there already, so what comes after it
// never happens: nobody hears about the kick or the dismissed group, and the history limits of the member are not set.
// Such a failure should only be logged, or the data should be read first.
func TestKnownIssue_ErrorAfterTheChangeCannotBeRetried(t *testing.T) {
	codes := map[string]int{"join directly": codeArgs, "accept": codeHandled, "kick": codeUserNotFound, "dismiss": codeDismissed}
	for _, op := range envWriteOps() {
		if codes[op.name] == 0 {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			var found []string
			for call := 1; ; call++ {
				e := newGroupEnv(t)
				e.db.failCall = call
				err := op.call(e)
				if e.db.failed == "" {
					break
				}
				if err != nil && len(e.db.writes) > 0 {
					found = append(found, e.db.failed)
					requireEnvCode(t, codes[op.name], op.call(e))
					require.Empty(t, e.conv.maxSeqs)
				}
			}
			require.Equal(t, envNotRepeatable[op.name], found)
		})
	}
}
