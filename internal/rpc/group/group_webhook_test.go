package group

import (
	"testing"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

var (
	envBefore = config.BeforeConfig{Enable: true, Timeout: 5}
	envAfter  = config.AfterConfig{Enable: true, Timeout: 5}
)

func envInvite(e *groupEnv) error {
	_, err := e.s.InviteUserToGroup(asUser("owner"), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1"}, Reason: "come in"})
	return err
}

func envCreate(e *groupEnv) error {
	_, err := e.s.CreateGroup(asUser("stranger1"), envCreateReq())
	return err
}

func envApply(e *groupEnv) error {
	_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
	return err
}

func envJoinDirectly(e *groupEnv) error {
	e.db.group(envGroup).NeedVerification = constant.Directly
	return envApply(e)
}

func envAccept(e *groupEnv) error {
	e.addRequest("stranger1", model.GroupRequest{ReqMsg: "hi", JoinSource: constant.JoinBySearch})
	_, err := e.s.GroupApplicationResponse(asUser("owner"), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: 1})
	return err
}

// The business system can stop an operation. Its error code reaches the caller and nothing is changed.
func TestGroupWebhook_BeforeCanRefuse(t *testing.T) {
	const refuse = `{"actionCode":0,"nextCode":1,"errCode":5001,"errMsg":"refused"}`
	for _, tt := range []struct {
		name, command string
		enable        func(w *config.Webhooks) *config.BeforeConfig
		call          func(e *groupEnv) error
	}{
		{"create", callbackstruct.CallbackBeforeCreateGroupCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeCreateGroup }, envCreate},
		{"create, members join", callbackstruct.CallbackBeforeMembersJoinGroupCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeMemberJoinGroup }, envCreate},
		{"invite", callbackstruct.CallbackBeforeInviteJoinGroupCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeInviteUserToGroup }, envInvite},
		{"invite, members join", callbackstruct.CallbackBeforeMembersJoinGroupCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeMemberJoinGroup }, envInvite},
		{"apply", callbackstruct.CallbackBeforeJoinGroupCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeApplyJoinGroup }, envApply},
		{"join directly", callbackstruct.CallbackBeforeMembersJoinGroupCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeMemberJoinGroup }, envJoinDirectly},
		{"accept application", callbackstruct.CallbackBeforeMembersJoinGroupCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeMemberJoinGroup }, envAccept},
		{"set info", callbackstruct.CallbackBeforeSetGroupInfoCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeSetGroupInfo }, func(e *groupEnv) error {
			return envInfoChange{name: envPtr("n")}.apply(e, "owner", "plain")
		}},
		{"set info ex", callbackstruct.CallbackBeforeSetGroupInfoExCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeSetGroupInfoEx }, func(e *groupEnv) error {
			return envInfoChange{name: envPtr("n")}.apply(e, "owner", "ex")
		}},
		{"set member", callbackstruct.CallbackBeforeSetGroupMemberInfoCommand, func(w *config.Webhooks) *config.BeforeConfig { return &w.BeforeSetGroupMemberInfo }, func(e *groupEnv) error {
			return envSetMember(e, "owner", envNickname(envGroup, "member1"))
		}},
	} {
		t.Run(tt.name+"/refused", func(t *testing.T) {
			e := newGroupEnv(t)
			hooks := e.useWebhooks(map[string]string{tt.command: refuse})
			*tt.enable(&e.cfg.WebhooksConfig) = envBefore
			requireEnvCode(t, 5001, tt.call(e))
			require.Len(t, hooks.received(t, tt.command), 1)
			e.requireUntouched()
		})
		t.Run(tt.name+"/unreadable answer", func(t *testing.T) {
			e := newGroupEnv(t)
			e.useWebhooks(map[string]string{tt.command: "not json"})
			*tt.enable(&e.cfg.WebhooksConfig) = envBefore
			requireEnvCode(t, codeData, tt.call(e))
			e.requireUntouched()
		})
		t.Run(tt.name+"/disabled", func(t *testing.T) {
			e := newGroupEnv(t)
			hooks := e.useWebhooks(map[string]string{tt.command: refuse})
			require.NoError(t, tt.call(e))
			require.Empty(t, hooks.received(t, tt.command))
		})
	}
	t.Run("not reachable", func(t *testing.T) {
		e := newGroupEnv(t) // the webhook address is empty
		e.cfg.WebhooksConfig.BeforeInviteUserToGroup = envBefore
		requireEnvCode(t, codeNetwork, envInvite(e))
		e.requireUntouched()
	})
}

func TestGroupWebhook_BeforeCreateGroup(t *testing.T) {
	e := newGroupEnv(t)
	hooks := e.useWebhooks(map[string]string{callbackstruct.CallbackBeforeCreateGroupCommand: `{"groupID":"other","groupName":"N","notification":"A","introduction":"I",
		"faceURL":"F","ex":"X","creatorUserID":"C","needVerification":1,"lookMemberInfo":1}`})
	e.cfg.WebhooksConfig.BeforeCreateGroup = envBefore
	require.NoError(t, envCreate(e))
	req := hooks.received(t, callbackstruct.CallbackBeforeCreateGroupCommand)[0]
	require.Equal(t, "callbackBeforeCreateGroupCommand", req["callbackCommand"])
	require.Equal(t, "op-1", req["operationID"])
	require.Equal(t, "friends", req["groupName"])
	require.Equal(t, []any{
		map[string]any{"userID": "stranger1", "roleLevel": 100.}, map[string]any{"userID": "stranger2", "roleLevel": 60.}, map[string]any{"userID": "member1", "roleLevel": 20.},
	}, req["initMemberList"])

	require.Nil(t, e.db.group("new"))
	g := e.db.group("other")
	require.NotNil(t, g)
	require.Equal(t, []string{"N", "A", "I", "F", "X", "C"}, []string{g.GroupName, g.Notification, g.Introduction, g.FaceURL, g.Ex, g.CreatorUserID})
	require.EqualValues(t, 1, g.NeedVerification)
	require.EqualValues(t, 1, g.LookMemberInfo)
}

func TestGroupWebhook_BeforeCreateGroupSetsApplyMemberFriend(t *testing.T) {
	e := newGroupEnv(t)
	e.useWebhooks(map[string]string{callbackstruct.CallbackBeforeCreateGroupCommand: `{"applyMemberFriend":1}`})
	e.cfg.WebhooksConfig.BeforeCreateGroup = envBefore
	require.NoError(t, envCreate(e))
	require.EqualValues(t, 1, e.db.group("new").ApplyMemberFriend)
}

func TestGroupWebhook_BeforeMembersJoinChangesMembers(t *testing.T) {
	for name, call := range map[string]func(e *groupEnv) error{"invite": envInvite, "join": envJoinDirectly, "accept": envAccept} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			hooks := e.useWebhooks(map[string]string{callbackstruct.CallbackBeforeMembersJoinGroupCommand: `{"memberCallbackList":[
				{"userID":"stranger1","nickname":"N","faceURL":"F","ex":"X","roleLevel":60,"muteEndTime":123456},{"userID":"unknown","nickname":"?"}]}`})
			e.cfg.WebhooksConfig.BeforeMemberJoinGroup = envBefore
			require.NoError(t, call(e))
			req := hooks.received(t, callbackstruct.CallbackBeforeMembersJoinGroupCommand)[0]
			require.Equal(t, envGroup, req["groupID"])
			require.Equal(t, "ex-g1", req["groupEx"])
			members := req["memberList"].([]any)
			require.Len(t, members, 1)
			require.Equal(t, "stranger1", members[0].(map[string]any)["userID"])
			m := e.db.member(envGroup, "stranger1")
			require.Equal(t, []string{"N", "F", "X"}, []string{m.Nickname, m.FaceURL, m.Ex})
			require.EqualValues(t, constant.GroupAdmin, m.RoleLevel)
			require.EqualValues(t, 123456, m.MuteEndTime.UnixMilli())
			require.Nil(t, e.db.member(envGroup, "unknown"))
		})
	}
}

func TestGroupWebhook_MemberWithoutUserIDIsSkipped(t *testing.T) {
	e := newGroupEnv(t)
	e.useWebhooks(map[string]string{callbackstruct.CallbackBeforeMembersJoinGroupCommand: `{"memberCallbackList":[null,{"nickname":"N"},{"userID":"stranger1","ex":"X"}]}`})
	e.cfg.WebhooksConfig.BeforeMemberJoinGroup = envBefore
	require.NoError(t, envInvite(e))
	require.Empty(t, e.db.member(envGroup, "stranger1").Nickname)
	require.Equal(t, "X", e.db.member(envGroup, "stranger1").Ex)
}

func TestGroupWebhook_BeforeInviteAndApplyRequests(t *testing.T) {
	e := newGroupEnv(t)
	hooks := e.useWebhooks(nil)
	e.cfg.WebhooksConfig.BeforeInviteUserToGroup, e.cfg.WebhooksConfig.BeforeApplyJoinGroup = envBefore, envBefore
	require.NoError(t, envInvite(e))
	req := hooks.received(t, callbackstruct.CallbackBeforeInviteJoinGroupCommand)[0]
	require.Equal(t, envGroup, req["groupID"])
	require.Equal(t, "come in", req["reason"])
	require.Equal(t, []any{"stranger1"}, req["invitedUserIDs"])

	join := envJoinReq()
	join.InviterUserID = "stranger2"
	_, err := e.s.JoinGroup(asUser("stranger2"), join)
	require.NoError(t, err)
	req = hooks.received(t, callbackstruct.CallbackBeforeJoinGroupCommand)[0]
	require.Equal(t, envGroup, req["groupID"])
	require.Equal(t, "stranger2", req["applyID"])
	require.Equal(t, "hi", req["reqMessage"])
}

func TestGroupWebhook_GroupTypeIsANumber(t *testing.T) {
	e := newGroupEnv(t)
	hooks := e.useWebhooks(nil)
	e.cfg.WebhooksConfig.BeforeApplyJoinGroup, e.cfg.WebhooksConfig.AfterDismissGroup = envBefore, envAfter
	require.NoError(t, envJoinDirectly(e))
	_, err := e.s.DismissGroup(asUser("owner"), &pbgroup.DismissGroupReq{GroupID: envGroup})
	require.NoError(t, err)
	require.Equal(t, "2", hooks.received(t, callbackstruct.CallbackBeforeJoinGroupCommand)[0]["groupType"])
	require.Equal(t, "2", hooks.received(t, callbackstruct.CallbackAfterDisMissGroupCommand)[0]["groupType"])
}

func TestGroupWebhook_BeforeSetGroupInfoChangesRequest(t *testing.T) {
	const answer = `{"groupID":"g1","groupName":"N","introduction":"I","faceURL":"F","ex":"X","needVerification":1,"lookMemberInfo":1,"applyMemberFriend":1}`
	for _, tt := range []struct{ variant, command string }{
		{"plain", callbackstruct.CallbackBeforeSetGroupInfoCommand}, {"ex", callbackstruct.CallbackBeforeSetGroupInfoExCommand},
	} {
		t.Run(tt.variant, func(t *testing.T) {
			e := newGroupEnv(t)
			hooks := e.useWebhooks(map[string]string{tt.command: answer})
			e.cfg.WebhooksConfig.BeforeSetGroupInfo, e.cfg.WebhooksConfig.BeforeSetGroupInfoEx = envBefore, envBefore
			require.NoError(t, envInfoChange{name: envPtr("asked"), ex: envPtr("asked"), verify: envPtr[int32](2), look: envPtr[int32](0), friend: envPtr[int32](0)}.apply(e, "owner", tt.variant))
			req := hooks.received(t, tt.command)[0]
			require.Equal(t, []any{envGroup, "asked", "asked", 2., 0., 0.},
				[]any{req["groupID"], req["groupName"], req["ex"], req["needVerification"], req["lookMemberInfo"], req["applyMemberFriend"]})
			g := e.db.group(envGroup)
			require.Equal(t, []string{"N", "I", "F", "X"}, []string{g.GroupName, g.Introduction, g.FaceURL, g.Ex})
			require.Equal(t, []int32{1, 1, 1}, []int32{g.NeedVerification, g.LookMemberInfo, g.ApplyMemberFriend})
		})
	}
}

func TestGroupWebhook_BeforeSetGroupMemberInfo(t *testing.T) {
	e := newGroupEnv(t)
	hooks := e.useWebhooks(map[string]string{callbackstruct.CallbackBeforeSetGroupMemberInfoCommand: `{"nickName":"N","faceURL":"F","ex":"X","roleLevel":60}`})
	e.cfg.WebhooksConfig.BeforeSetGroupMemberInfo = envBefore
	require.NoError(t, envSetMember(e, "owner", &pbgroup.SetGroupMemberInfo{GroupID: envGroup, UserID: "member1", Nickname: wrapperspb.String("asked"),
		FaceURL: wrapperspb.String("f"), Ex: wrapperspb.String("e"), RoleLevel: wrapperspb.Int32(20)}, envNickname(envGroup, "member2")))
	reqs := hooks.received(t, callbackstruct.CallbackBeforeSetGroupMemberInfoCommand)
	require.Len(t, reqs, 2) // one for each member
	require.Equal(t, envGroup, reqs[0]["groupID"])
	require.Equal(t, "member1", reqs[0]["userID"])
	require.Equal(t, "asked", reqs[0]["nickName"])
	require.Equal(t, "member2", reqs[1]["userID"])
	m := e.db.member(envGroup, "member1")
	require.Equal(t, []string{"N", "F", "X"}, []string{m.Nickname, m.FaceURL, m.Ex})
	require.EqualValues(t, constant.GroupAdmin, m.RoleLevel)
}

// Fields the business system leaves out of its answer keep the value of the request.
func TestGroupWebhook_BeforeSetGroupInfoKeepsMissingFields(t *testing.T) {
	for variant, command := range map[string]string{"plain": callbackstruct.CallbackBeforeSetGroupInfoCommand, "ex": callbackstruct.CallbackBeforeSetGroupInfoExCommand} {
		for name, answer := range map[string]string{"go on": `{"actionCode":0,"errCode":0}`, "only group id": `{"groupID":"g1"}`, "one field": `{"faceURL":"checked"}`} {
			t.Run(variant+"/"+name, func(t *testing.T) {
				e := newGroupEnv(t)
				e.useWebhooks(map[string]string{command: answer})
				e.cfg.WebhooksConfig.BeforeSetGroupInfo, e.cfg.WebhooksConfig.BeforeSetGroupInfoEx = envBefore, envBefore
				require.NoError(t, envInfoChange{name: envPtr("n"), announcement: envPtr("a"), introduction: envPtr("i"), face: envPtr("f"), ex: envPtr("x"),
					verify: envPtr[int32](1), look: envPtr[int32](1), friend: envPtr[int32](1)}.apply(e, "owner", variant))
				face := "f"
				if name == "one field" {
					face = "checked"
				}
				g := e.db.group(envGroup)
				require.Equal(t, []string{"n", "a", "i", face, "x"}, []string{g.GroupName, g.Notification, g.Introduction, g.FaceURL, g.Ex})
				require.Equal(t, []int32{1, 1, 1}, []int32{g.NeedVerification, g.LookMemberInfo, g.ApplyMemberFriend})
			})
		}
	}
}

func TestGroupWebhook_After(t *testing.T) {
	for _, tt := range []struct {
		name, command string
		enable        func(w *config.Webhooks) *config.AfterConfig
		call          func(e *groupEnv) error
		want          map[string]any // must be in the request
	}{
		{"kick", callbackstruct.CallbackAfterKickGroupCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterKickGroupMember }, func(e *groupEnv) error {
			_, err := e.s.KickGroupMember(asUser("owner"), &pbgroup.KickGroupMemberReq{GroupID: envGroup, KickedUserIDs: []string{"member1"}, Reason: "spam"})
			return err
		}, map[string]any{"kickedUserIDs": []any{"member1"}, "reason": "spam"}},
		{"quit", callbackstruct.CallbackAfterQuitGroupCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterQuitGroup }, func(e *groupEnv) error {
			_, err := e.s.QuitGroup(asUser("member1"), &pbgroup.QuitGroupReq{GroupID: envGroup})
			return err
		}, map[string]any{"userID": "member1"}},
		{"dismiss", callbackstruct.CallbackAfterDisMissGroupCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterDismissGroup }, func(e *groupEnv) error {
			_, err := e.s.DismissGroup(asUser("owner"), &pbgroup.DismissGroupReq{GroupID: envGroup})
			return err
		}, map[string]any{"ownerID": "owner", "membersID": []any{"owner", "admin1", "admin2", "member1", "member2"}}},
		{"transfer", callbackstruct.CallbackAfterTransferGroupOwnerCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterTransferGroupOwner }, func(e *groupEnv) error {
			_, err := e.s.TransferGroupOwner(asUser("owner"), &pbgroup.TransferGroupOwnerReq{GroupID: envGroup, OldOwnerUserID: "owner", NewOwnerUserID: "member1"})
			return err
		}, map[string]any{"oldOwnerUserID": "owner", "newOwnerUserID": "member1"}},
		{"invite", callbackstruct.CallbackAfterJoinGroupCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterJoinGroup }, envInvite,
			map[string]any{"reqMessage": "come in", "joinSource": 2., "inviterUserID": "stranger1"}},
		{"join", callbackstruct.CallbackAfterJoinGroupCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterJoinGroup }, envJoinDirectly,
			map[string]any{"reqMessage": "hi", "inviterUserID": "stranger1"}},
		{"accept", callbackstruct.CallbackAfterJoinGroupCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterJoinGroup }, envAccept,
			map[string]any{"reqMessage": "hi", "joinSource": 3., "inviterUserID": "stranger1"}},
		{"set info", callbackstruct.CallbackAfterSetGroupInfoCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterSetGroupInfo }, func(e *groupEnv) error {
			return envInfoChange{name: envPtr("n"), announcement: envPtr("a"), introduction: envPtr("i"), face: envPtr("f"), ex: envPtr("x"),
				verify: envPtr[int32](1), look: envPtr[int32](1), friend: envPtr[int32](1)}.apply(e, "owner", "plain")
		}, map[string]any{"groupName": "n", "notification": "a", "introduction": "i", "faceURL": "f", "ex": "x", "needVerification": 1., "lookMemberInfo": 1., "applyMemberFriend": 1.}},
		{"set info ex", callbackstruct.CallbackAfterSetGroupInfoExCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterSetGroupInfoEx }, func(e *groupEnv) error {
			return envInfoChange{name: envPtr("n"), introduction: envPtr("i"), ex: envPtr("x"), verify: envPtr[int32](1),
				look: envPtr[int32](1), friend: envPtr[int32](1)}.apply(e, "owner", "ex")
		}, map[string]any{"groupName": "n", "introduction": "i", "ex": "x", "needVerification": 1., "lookMemberInfo": 1., "applyMemberFriend": 1., "faceURL": nil, "notification": nil}},
		{"set member", callbackstruct.CallbackAfterSetGroupMemberInfoCommand, func(w *config.Webhooks) *config.AfterConfig { return &w.AfterSetGroupMemberInfo }, func(e *groupEnv) error {
			return envSetMember(e, "owner", &pbgroup.SetGroupMemberInfo{GroupID: envGroup, UserID: "member1", Nickname: wrapperspb.String("n"),
				FaceURL: wrapperspb.String("f"), Ex: wrapperspb.String("e"), RoleLevel: wrapperspb.Int32(60)})
		}, map[string]any{"userID": "member1", "nickName": "n", "faceURL": "f", "ex": "e", "roleLevel": 60.}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			hooks := e.useWebhooks(nil)
			*tt.enable(&e.cfg.WebhooksConfig) = envAfter
			require.NoError(t, tt.call(e))
			reqs := hooks.received(t, tt.command)
			require.Len(t, reqs, 1)
			require.Equal(t, tt.command, reqs[0]["callbackCommand"])
			require.Equal(t, envGroup, reqs[0]["groupID"])
			for k, v := range tt.want {
				require.Equal(t, v, reqs[0][k], k)
			}
		})
		t.Run(tt.name+"/failed operation", func(t *testing.T) {
			e := newGroupEnv(t)
			hooks := e.useWebhooks(nil)
			*tt.enable(&e.cfg.WebhooksConfig) = envAfter
			for _, write := range []string{"CreateGroup", "HandlerGroupRequest", "DeleteGroupMember", "DismissGroup", "TransferGroupOwner", "UpdateGroup", "UpdateGroupMembers"} {
				e.db.fail[write] = errs.New("write failed").Wrap()
			}
			require.Error(t, tt.call(e))
			require.Empty(t, hooks.received(t, tt.command))
		})
	}
}

// An application that waits for an answer, or is refused, is no join.
func TestGroupWebhook_AfterJoinOnlyForMembers(t *testing.T) {
	e := newGroupEnv(t)
	hooks := e.useWebhooks(nil)
	e.cfg.WebhooksConfig.AfterJoinGroup = envAfter
	require.NoError(t, envApply(e))
	_, err := e.s.GroupApplicationResponse(asUser("owner"), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: -1})
	require.NoError(t, err)
	require.Empty(t, hooks.received(t, callbackstruct.CallbackAfterJoinGroupCommand))
}

func TestGroupWebhook_AfterCreateGroupListsEverybodyOnce(t *testing.T) {
	e := newGroupEnv(t)
	hooks := e.useWebhooks(nil)
	e.cfg.WebhooksConfig.AfterCreateGroup = envAfter
	require.NoError(t, envCreate(e))
	req := hooks.received(t, callbackstruct.CallbackAfterCreateGroupCommand)[0]
	require.Equal(t, "new", req["groupID"])
	member := func(id string, role float64) any { return map[string]any{"userID": id, "roleLevel": role} }
	require.ElementsMatch(t, []any{member("stranger1", 100), member("stranger2", 60), member("member1", 20)}, req["initMemberList"])
}

func TestGroupWebhook_AfterDismissGroupHasDeletedMembers(t *testing.T) {
	e := newGroupEnv(t)
	hooks := e.useWebhooks(nil)
	e.cfg.WebhooksConfig.AfterDismissGroup = envAfter
	_, err := e.s.DismissGroup(asUser("owner"), &pbgroup.DismissGroupReq{GroupID: envGroup, DeleteMember: true})
	require.NoError(t, err)
	require.Empty(t, e.db.userIDs(envGroup))
	require.Equal(t, []any{"owner", "admin1", "admin2", "member1", "member2"}, hooks.received(t, callbackstruct.CallbackAfterDisMissGroupCommand)[0]["membersID"])
}

func TestGroupWebhook_BeforeSetGroupInfoChangesAnnouncement(t *testing.T) {
	for variant, command := range map[string]string{"plain": callbackstruct.CallbackBeforeSetGroupInfoCommand, "ex": callbackstruct.CallbackBeforeSetGroupInfoExCommand} {
		t.Run(variant, func(t *testing.T) {
			e := newGroupEnv(t)
			e.useWebhooks(map[string]string{command: `{"groupID":"g1","groupName":"N","notification":"checked"}`})
			e.cfg.WebhooksConfig.BeforeSetGroupInfo, e.cfg.WebhooksConfig.BeforeSetGroupInfoEx = envBefore, envBefore
			require.NoError(t, envInfoChange{announcement: envPtr("asked")}.apply(e, "owner", variant))
			require.Equal(t, "N", e.db.group(envGroup).GroupName)
			require.Equal(t, "checked", e.db.group(envGroup).Notification)
		})
	}
}
