package group

import (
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
				default:
					require.NoError(t, op.call(e), "retry after call %d, %s", call, e.db.failed)
				}
			}
		})
	}
}

// These requests are rejected when they are sent again, so once the change is stored a failure to read data that is only
// needed for the notification must not be returned, and must not stop what comes after it.
func TestGroupWrites_NotificationDataFailureIsNotReturned(t *testing.T) {
	limits := map[string]map[string]int64{"join directly": {"stranger1": 0}, "accept": {"stranger1": 0}, "kick": {"member1": 100}, "dismiss": {}}
	for _, op := range envWriteOps() {
		want, ok := limits[op.name]
		if !ok {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			for call := 1; ; call++ {
				e := newGroupEnv(t)
				e.db.failCall = call
				err := op.call(e)
				if e.db.failed == "" {
					break
				}
				if len(e.db.writes) > 0 {
					require.NoError(t, err, "call %d, %s", call, e.db.failed)
					require.Equal(t, want, e.conv.maxSeqs)
				}
			}
		})
	}
}
