package group

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

func envCreateReq() *pbgroup.CreateGroupReq {
	return &pbgroup.CreateGroupReq{
		OwnerUserID: "stranger1", AdminUserIDs: []string{"stranger2"}, MemberUserIDs: []string{"member1"},
		GroupInfo: &sdkws.GroupInfo{GroupID: "new", GroupName: "friends", GroupType: constant.WorkingGroup, CreatorUserID: "stranger1", NeedVerification: constant.Directly},
	}
}

func TestCreateGroup_StoresMembersAndNotifies(t *testing.T) {
	e := newGroupEnv(t)
	start := time.Now()
	resp, err := e.s.CreateGroup(asUser("stranger1"), envCreateReq())
	require.NoError(t, err)

	require.Equal(t, "new", resp.GroupInfo.GroupID)
	require.Equal(t, "stranger1", resp.GroupInfo.OwnerUserID)
	require.EqualValues(t, 3, resp.GroupInfo.MemberCount)
	stored := e.db.group("new")
	require.Equal(t, "friends", stored.GroupName)
	require.Equal(t, "stranger1", stored.CreatorUserID)
	require.EqualValues(t, constant.Directly, stored.NeedVerification)
	for userID, role := range map[string]int32{"stranger1": constant.GroupOwner, "stranger2": constant.GroupAdmin, "member1": constant.GroupOrdinaryUsers} {
		m := e.db.member("new", userID)
		require.NotNil(t, m, userID)
		require.Equal(t, role, m.RoleLevel, userID)
		require.EqualValues(t, constant.JoinByInvitation, m.JoinSource)
		require.Equal(t, "stranger1", m.InviterUserID)
		require.Equal(t, "stranger1", m.OperatorUserID)
		require.Zero(t, m.MuteEndTime.UnixMilli())
		require.False(t, m.JoinTime.Before(start))
	}

	var tips sdkws.GroupCreatedTips
	n := e.notice(constant.GroupCreatedNotification, &tips)
	require.Equal(t, "new", n.RecvID)
	require.Equal(t, "new", tips.Group.GroupID)
	require.Equal(t, "stranger1", tips.OpUser.UserID)
	require.Equal(t, "nick-stranger1", tips.OpUser.Nickname)
	require.Equal(t, "stranger1", tips.GroupOwnerUser.UserID)
}

func TestCreateGroup_OnlyOwner(t *testing.T) {
	e := newGroupEnv(t)
	resp, err := e.s.CreateGroup(asUser("stranger1"), &pbgroup.CreateGroupReq{OwnerUserID: "stranger1", GroupInfo: &sdkws.GroupInfo{GroupType: constant.WorkingGroup}})
	require.NoError(t, err)
	require.EqualValues(t, 1, resp.GroupInfo.MemberCount)
	require.Regexp(t, `^\d+$`, resp.GroupInfo.GroupID) // generated
	require.Equal(t, []string{"stranger1"}, e.db.userIDs(resp.GroupInfo.GroupID))
}

func TestCreateGroup_AnnouncementIsNotifiedToo(t *testing.T) {
	e := newGroupEnv(t)
	req := envCreateReq()
	req.GroupInfo.Notification = "welcome"
	_, err := e.s.CreateGroup(asUser("stranger1"), req)
	require.NoError(t, err)
	sent := e.notices()
	require.Equal(t, []int32{constant.GroupCreatedNotification, constant.GroupInfoSetAnnouncementNotification}, noticeTypes(sent))
	var tips sdkws.GroupInfoSetAnnouncementTips
	sent[1].decode(t, &tips)
	require.Equal(t, "welcome", tips.Group.Notification)
	require.True(t, sent[1].Data.Options[constant.IsSendMsg])
}

func TestCreateGroup_RejectsInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name   string
		op     string
		change func(e *groupEnv, r *pbgroup.CreateGroupReq)
		code   int
	}{
		{"normal group type", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.GroupInfo.GroupType = constant.NormalGroup }, codeArgs},
		{"super group type", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.GroupInfo.GroupType = constant.SuperGroup }, codeArgs},
		{"no owner", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.OwnerUserID = "" }, codeArgs},
		{"member repeated", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.MemberUserIDs = []string{"member1", "member1"} }, codeArgs},
		{"admin is also a member", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.MemberUserIDs = []string{"stranger2"} }, codeArgs},
		{"owner is also a member", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.MemberUserIDs = []string{"stranger1"} }, codeArgs},
		{"unknown member", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.MemberUserIDs = []string{"nobody"} }, codeUserNotFound},
		{"owner is somebody else", "member1", func(*groupEnv, *pbgroup.CreateGroupReq) {}, codeNoPermission},
		{"group id is used", "stranger1", func(_ *groupEnv, r *pbgroup.CreateGroupReq) { r.GroupInfo.GroupID = envGroup }, codeGroupExists},
		{"no free group id", "stranger1", func(e *groupEnv, r *pbgroup.CreateGroupReq) { r.GroupInfo.GroupID, e.db.groupIDTaken = "", true }, codeData},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			req := envCreateReq()
			tt.change(e, req)
			_, err := e.s.CreateGroup(asUser(tt.op), req)
			requireEnvCode(t, tt.code, err)
			e.requireUntouched()
		})
	}
}

func TestCreateGroup_DependencyFails(t *testing.T) {
	for name, breakIt := range map[string]func(e *groupEnv, r *pbgroup.CreateGroupReq){
		"user service":        func(e *groupEnv, _ *pbgroup.CreateGroupReq) { e.users.err = errEnvDown },
		"write":               func(e *groupEnv, _ *pbgroup.CreateGroupReq) { e.db.fail["CreateGroup"] = errEnvDown },
		"checking a given id": func(e *groupEnv, _ *pbgroup.CreateGroupReq) { e.db.fail["TakeGroup"] = errEnvDown },
		"checking a generated id": func(e *groupEnv, r *pbgroup.CreateGroupReq) {
			r.GroupInfo.GroupID = ""
			e.db.fail["TakeGroup"] = errEnvDown
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			req := envCreateReq()
			breakIt(e, req)
			_, err := e.s.CreateGroup(asUser("stranger1"), req)
			require.ErrorIs(t, err, errEnvDown)
			e.requireUntouched()
		})
	}
}

func TestGenGroupID_SkipsUsedIDs(t *testing.T) {
	e := newGroupEnv(t)
	// The first two candidates exist, the third one is free.
	e.db.groupIDTaken = true
	e.db.fail["TakeGroup"] = errs.ErrRecordNotFound.Wrap()
	e.db.failAt["TakeGroup"] = 3
	var id string
	require.NoError(t, e.s.GenGroupID(asUser("owner"), &id))
	require.Regexp(t, `^\d+$`, id)
	require.Equal(t, 3, e.db.calls["TakeGroup"])
}

// KNOWN ISSUE, current behavior. An app administrator who creates a group for others is counted as a member although
// he does not join, so the count is one too high in the response, in the notification and in the webhook.
func TestKnownIssue_CreateGroupByAppAdminCountsTheAdmin(t *testing.T) {
	e := newGroupEnv(t)
	resp, err := e.s.CreateGroup(asUser(envAdmin), envCreateReq())
	require.NoError(t, err)
	require.Len(t, e.db.userIDs("new"), 3)
	require.EqualValues(t, 4, resp.GroupInfo.MemberCount) // should be 3
	var tips sdkws.GroupCreatedTips
	e.notice(constant.GroupCreatedNotification, &tips)
	require.EqualValues(t, 4, tips.Group.MemberCount)
	require.Len(t, tips.MemberList, 3)
}

// KNOWN ISSUE, current behavior. The member list of the "group created" notification stops at the operator. The owner
// is always first, so when he creates the group himself the list only has him. It should have all members.
func TestKnownIssue_GroupCreatedTipsOnlyListTheOwner(t *testing.T) {
	e := newGroupEnv(t)
	_, err := e.s.CreateGroup(asUser("stranger1"), envCreateReq())
	require.NoError(t, err)
	var tips sdkws.GroupCreatedTips
	e.notice(constant.GroupCreatedNotification, &tips)
	require.EqualValues(t, 3, tips.Group.MemberCount)
	require.Len(t, tips.MemberList, 1)
	require.Equal(t, "stranger1", tips.MemberList[0].UserID)
}

// The SDK puts the conversation id, which contains the group id, into SQL statements.
func TestCreateGroup_ChosenGroupID(t *testing.T) {
	for _, id := range []string{"g'1", `g"1`, "g`1", "g;1", `g\1`, "g 1", " g1", "g1 ", "g\t1", "g\n1", "g\r1", "g\v1", "g\x001", "g\x1b1", "g\x7f1",
		"g\u00851", "g\u00a01", "g\u20281", "g\u30001", " ", `x" (a); DELETE FROM local_friends; --`} {
		t.Run(fmt.Sprintf("rejects %q", id), func(t *testing.T) {
			e := newGroupEnv(t)
			req := envCreateReq()
			req.GroupInfo.GroupID = id
			_, err := e.s.CreateGroup(asUser("stranger1"), req)
			requireEnvCode(t, codeArgs, err)
			require.Nil(t, e.db.group(id))
			e.requireUntouched()
		})
	}
	for _, id := range []string{"1", "1234567890", "Team-A_1.x@corp#2:3", "\u7fa4\u7ec4\u4e00", "\u00e9quipe", "\U0001f600", "b7f1c0de-0000-4000-8000-0123456789ab", "a/b+c="} {
		t.Run(fmt.Sprintf("accepts %q", id), func(t *testing.T) {
			e := newGroupEnv(t)
			req := envCreateReq()
			req.GroupInfo.GroupID = id
			resp, err := e.s.CreateGroup(asUser("stranger1"), req)
			require.NoError(t, err)
			require.Equal(t, id, resp.GroupInfo.GroupID)
			require.Len(t, e.db.userIDs(id), 3)
		})
	}
}

func TestCreateGroup_GroupIDFromWebhookIsCheckedToo(t *testing.T) {
	e := newGroupEnv(t)
	e.useWebhooks(map[string]string{callbackstruct.CallbackBeforeCreateGroupCommand: `{"groupID":"g 1"}`})
	e.cfg.WebhooksConfig.BeforeCreateGroup = envBefore
	requireEnvCode(t, codeArgs, envCreate(e))
	e.requireUntouched()
}

// Groups which got such an id before it was forbidden can be used as before.
func TestGroupWithForbiddenIDStillWorks(t *testing.T) {
	const id = "it's; mine"
	e := newGroupEnv(t)
	e.addGroup(id, map[string]int32{"owner": constant.GroupOwner, "member1": constant.GroupOrdinaryUsers})
	_, err := e.s.InviteUserToGroup(asUser("owner"), &pbgroup.InviteUserToGroupReq{GroupID: id, InvitedUserIDs: []string{"stranger1"}})
	require.NoError(t, err)
	_, err = e.s.SetGroupInfoEx(asUser("owner"), &pbgroup.SetGroupInfoExReq{GroupID: id, GroupName: wrapperspb.String("renamed")})
	require.NoError(t, err)
	require.Equal(t, "renamed", e.db.group(id).GroupName)
	_, err = e.s.QuitGroup(asUser("member1"), &pbgroup.QuitGroupReq{GroupID: id})
	require.NoError(t, err)
	require.Equal(t, []string{"owner", "stranger1"}, e.db.userIDs(id))
}

func TestInviteUserToGroup_JoinsDirectly(t *testing.T) {
	for _, tt := range []struct {
		name string
		mode int32
		op   string
	}{
		{"member invites, only applications are verified", constant.ApplyNeedVerificationInviteDirectly, "member1"},
		{"member invites, nothing is verified", constant.Directly, "member1"},
		{"owner invites, everything is verified", constant.AllNeedVerification, "owner"},
		{"admin invites, everything is verified", constant.AllNeedVerification, "admin1"},
		{"app admin invites, everything is verified", constant.AllNeedVerification, envAdmin},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).NeedVerification = tt.mode
			_, err := e.s.InviteUserToGroup(asUser(tt.op), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1", "stranger2"}})
			require.NoError(t, err)
			require.Empty(t, e.db.requests)
			for _, userID := range []string{"stranger1", "stranger2"} {
				m := e.db.member(envGroup, userID)
				require.NotNil(t, m)
				require.EqualValues(t, constant.GroupOrdinaryUsers, m.RoleLevel)
				require.EqualValues(t, constant.JoinByInvitation, m.JoinSource)
				require.Equal(t, tt.op, m.InviterUserID)
				require.Equal(t, tt.op, m.OperatorUserID)
				// New members see messages after the current one, and no longer have the limit set when they left.
				require.EqualValues(t, 101, e.msg.minSeqs[userID])
				maxSeq, ok := e.conv.maxSeqs[userID]
				require.True(t, ok)
				require.Zero(t, maxSeq)
			}
			require.ElementsMatch(t, []string{"stranger1", "stranger2"}, e.conv.created)

			var tips sdkws.MemberInvitedTips
			n := e.notice(constant.MemberInvitedNotification, &tips)
			require.Equal(t, envGroup, n.RecvID)
			require.Equal(t, tt.op, tips.OpUser.UserID)
			require.Equal(t, tt.op, tips.InviterUser.UserID)
			require.Len(t, tips.InvitedUserList, 2)
			require.EqualValues(t, 7, tips.Group.MemberCount)
			require.Equal(t, "owner", tips.Group.OwnerUserID)
		})
	}
}

func TestInviteUserToGroup_HistoryForNewMembers(t *testing.T) {
	e := newGroupEnv(t)
	e.cfg.RpcConfig.EnableHistoryForNewMembers = true
	_, err := e.s.InviteUserToGroup(asUser("owner"), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1"}})
	require.NoError(t, err)
	require.Empty(t, e.msg.minSeqs)
	require.Equal(t, []string{"stranger1"}, e.conv.created)
}

func TestInviteUserToGroup_MemberInvitationNeedsApproval(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).NeedVerification = constant.AllNeedVerification
	_, err := e.s.InviteUserToGroup(asUser("member1"), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1", "stranger2"}})
	require.NoError(t, err)
	require.Len(t, e.db.userIDs(envGroup), 5) // nobody joined
	require.Empty(t, e.conv.created)
	for _, userID := range []string{"stranger1", "stranger2"} {
		r := e.db.request(envGroup, userID)
		require.NotNil(t, r)
		require.Zero(t, r.HandleResult)
		require.Equal(t, "member1", r.InviterUserID)
		require.EqualValues(t, constant.JoinByInvitation, r.JoinSource)
	}
	sent := e.notices()
	// Owner, both admins and the inviter hear about each of the two applications.
	receivers := []string{"owner", "admin1", "admin2", "member1"}
	require.ElementsMatch(t, append(receivers, receivers...), noticeReceivers(sent, constant.JoinGroupApplicationNotification))
	require.Len(t, sent, 8)
	var tips sdkws.JoinGroupApplicationTips
	sent[0].decode(t, &tips)
	require.Equal(t, "stranger1", tips.Request.UserInfo.UserID)
	require.Equal(t, "member1", tips.Request.InviterUserID)
	require.NotEmpty(t, tips.Uuid)
}

func TestInviteUserToGroup_RejectsInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name    string
		groupID string
		users   []string
		status  int32
		code    int
	}{
		{"nobody invited", envGroup, nil, 0, codeArgs},
		{"user repeated", envGroup, []string{"stranger1", "stranger1"}, 0, codeArgs},
		{"unknown group", "nope", []string{"stranger1"}, 0, codeNotFound},
		{"dismissed group", envGroup, []string{"stranger1"}, constant.GroupStatusDismissed, codeDismissed},
		{"unknown user", envGroup, []string{"stranger1", "nobody"}, 0, codeNotFound},
		{"already a member", envGroup, []string{"stranger1", "member2"}, 0, codeDuplicateKey},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).Status = tt.status
			_, err := e.s.InviteUserToGroup(asUser("owner"), &pbgroup.InviteUserToGroupReq{GroupID: tt.groupID, InvitedUserIDs: tt.users})
			requireEnvCode(t, tt.code, err)
			e.requireUntouched()
		})
	}
}

func TestInviteUserToGroup_MutedGroupStillAcceptsMembers(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).Status = constant.GroupStatusMuted
	_, err := e.s.InviteUserToGroup(asUser("member1"), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1"}})
	require.NoError(t, err)
	require.NotNil(t, e.db.member(envGroup, "stranger1"))
}

func envManyUsers(e *groupEnv, n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("u%03d", i)
		e.addUser(ids[i])
	}
	return ids
}

// Members are added and announced in batches of 50.
func TestInviteUserToGroup_Batches(t *testing.T) {
	for n, batches := range map[int][]int{1: {1}, 49: {49}, 50: {50}, 51: {50, 1}, 100: {50, 50}, 101: {50, 50, 1}} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			e := newGroupEnv(t)
			ids := envManyUsers(e, n)
			_, err := e.s.InviteUserToGroup(asUser("owner"), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: ids})
			require.NoError(t, err)
			require.Len(t, e.db.userIDs(envGroup), 5+n)
			require.Equal(t, ids, e.conv.created)
			require.Len(t, e.conv.maxSeqs, n)
			var got []int
			for _, notice := range e.notices() {
				require.EqualValues(t, constant.MemberInvitedNotification, notice.Type)
				var tips sdkws.MemberInvitedTips
				notice.decode(t, &tips)
				got = append(got, len(tips.InvitedUserList))
			}
			require.Equal(t, batches, got)
		})
	}
}

func TestInviteUserToGroup_DependencyFails(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mode    int32
		breakIt func(e *groupEnv)
	}{
		{"user service", 0, func(e *groupEnv) { e.users.err = errEnvDown }},
		{"member lookup", 0, func(e *groupEnv) { e.db.fail["FindGroupMembers"] = errEnvDown }},
		{"operator lookup", 0, func(e *groupEnv) { e.db.fail["TakeGroupMember"] = errEnvDown }},
		{"write member", 0, func(e *groupEnv) { e.db.fail["CreateGroup"] = errEnvDown }},
		{"write application", constant.AllNeedVerification, func(e *groupEnv) { e.db.fail["CreateGroupRequest"] = errEnvDown }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).NeedVerification = tt.mode
			tt.breakIt(e)
			_, err := e.s.InviteUserToGroup(asUser("member1"), &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: []string{"stranger1"}})
			require.ErrorIs(t, err, errEnvDown)
			e.requireUntouched()
		})
	}
}

// All users are added, or none, however many they are.
func TestInviteUserToGroup_AddsAllOrNone(t *testing.T) {
	e := newGroupEnv(t)
	ids := envManyUsers(e, 51)
	req := &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: append(ids, "member1")}
	_, err := e.s.InviteUserToGroup(asUser("owner"), req) // the last one is a member already
	requireEnvCode(t, codeDuplicateKey, err)
	require.Len(t, e.db.userIDs(envGroup), 5)
	e.requireUntouched()

	req.InvitedUserIDs = ids
	_, err = e.s.InviteUserToGroup(asUser("owner"), req)
	require.NoError(t, err)
	require.Len(t, e.db.userIDs(envGroup), 56)
	require.Equal(t, []string{"CreateGroup"}, e.db.writes)
}

func TestInviteUserToGroup_ConversationFailureUndoesTheInvitation(t *testing.T) {
	for name, breakIt := range map[string]func(e *groupEnv, err error){
		"conversation service": func(e *groupEnv, err error) { e.conv.createErr = err },
		"current seq":          func(e *groupEnv, err error) { e.msg.maxSeqErr = err },
		"min seq":              func(e *groupEnv, err error) { e.msg.minSeqErr = err },
		"reset max seq":        func(e *groupEnv, err error) { e.conv.maxSeqErr = err },
	} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			ids := envManyUsers(e, 51)
			req := &pbgroup.InviteUserToGroupReq{GroupID: envGroup, InvitedUserIDs: ids}
			breakIt(e, errEnvDown)
			_, err := e.s.InviteUserToGroup(asUser("owner"), req)
			require.ErrorIs(t, err, errEnvDown)
			require.Len(t, e.db.userIDs(envGroup), 5)
			require.Empty(t, e.notices())
			breakIt(e, nil)
			_, err = e.s.InviteUserToGroup(asUser("owner"), req)
			require.NoError(t, err)
			require.Len(t, e.db.userIDs(envGroup), 56)
			require.Len(t, e.notices(), 2)
		})
	}
}

func envJoinReq() *pbgroup.JoinGroupReq {
	return &pbgroup.JoinGroupReq{GroupID: envGroup, InviterUserID: "stranger1", ReqMessage: "hi", JoinSource: constant.JoinByQRCode, Ex: "ex"}
}

func TestJoinGroup_Directly(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).NeedVerification = constant.Directly
	_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
	require.NoError(t, err)
	m := e.db.member(envGroup, "stranger1")
	require.NotNil(t, m)
	require.EqualValues(t, constant.GroupOrdinaryUsers, m.RoleLevel)
	require.Equal(t, "stranger1", m.OperatorUserID)
	require.Empty(t, e.db.requests)
	require.EqualValues(t, 101, e.msg.minSeqs["stranger1"])
	require.Equal(t, []string{"stranger1"}, e.conv.created)
	require.Equal(t, map[string]int64{"stranger1": 0}, e.conv.maxSeqs)

	var tips sdkws.MemberEnterTips
	n := e.notice(constant.MemberEnterNotification, &tips)
	require.Equal(t, envGroup, n.RecvID)
	require.Equal(t, "stranger1", tips.EntrantUser.UserID)
	require.Equal(t, "nick-stranger1", tips.EntrantUser.Nickname)
	require.EqualValues(t, 6, tips.Group.MemberCount)
	require.NotZero(t, tips.OperationTime)
}

func TestJoinGroup_DirectlyWithHistory(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).NeedVerification = constant.Directly
	e.cfg.RpcConfig.EnableHistoryForNewMembers = true
	_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
	require.NoError(t, err)
	require.Empty(t, e.msg.minSeqs)
}

func TestJoinGroup_CreatesApplication(t *testing.T) {
	for name, mode := range map[string]int32{"applications are verified": constant.ApplyNeedVerificationInviteDirectly, "everything is verified": constant.AllNeedVerification} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).NeedVerification = mode
			_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
			require.NoError(t, err)
			require.Nil(t, e.db.member(envGroup, "stranger1"))
			r := e.db.request(envGroup, "stranger1")
			require.NotNil(t, r)
			require.Equal(t, "hi", r.ReqMsg)
			require.Equal(t, "ex", r.Ex)
			require.EqualValues(t, constant.JoinByQRCode, r.JoinSource)
			require.Zero(t, r.HandleResult)
			require.Empty(t, r.InviterUserID)

			sent := e.notices()
			require.Len(t, sent, 4)
			require.ElementsMatch(t, []string{"owner", "admin1", "admin2", "stranger1"}, noticeReceivers(sent, constant.JoinGroupApplicationNotification))
			var tips sdkws.JoinGroupApplicationTips
			sent[0].decode(t, &tips)
			require.Equal(t, "stranger1", tips.Applicant.UserID)
			require.Equal(t, "hi", tips.ReqMsg)
			require.Equal(t, envGroup, tips.Group.GroupID)
		})
	}
}

func TestJoinGroup_ApplyAgainReplacesTheApplication(t *testing.T) {
	for name, result := range map[string]int32{"pending": 0, "refused": constant.GroupResponseRefuse, "accepted, then left": constant.GroupResponseAgree} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.addRequest("stranger1", model.GroupRequest{ReqMsg: "old", HandleResult: result, HandledMsg: "old answer"})
			_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
			require.NoError(t, err)
			require.Len(t, e.db.requests, 1)
			require.Equal(t, "hi", e.db.requests[0].ReqMsg)
			require.Zero(t, e.db.requests[0].HandleResult)
			require.Empty(t, e.db.requests[0].HandledMsg)
		})
	}
}

func TestJoinGroup_RejectsInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(e *groupEnv, r *pbgroup.JoinGroupReq)
		code   int
	}{
		{"unknown user", func(_ *groupEnv, r *pbgroup.JoinGroupReq) { r.InviterUserID = "nobody" }, codeNotFound},
		{"unknown group", func(_ *groupEnv, r *pbgroup.JoinGroupReq) { r.GroupID = "nope" }, codeNotFound},
		{"dismissed group", func(e *groupEnv, _ *pbgroup.JoinGroupReq) {
			e.db.group(envGroup).Status = constant.GroupStatusDismissed
		}, codeDismissed},
		{"already a member", func(_ *groupEnv, r *pbgroup.JoinGroupReq) { r.InviterUserID = "member1" }, codeArgs},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			req := envJoinReq()
			tt.change(e, req)
			_, err := e.s.JoinGroup(asUser(req.InviterUserID), req)
			requireEnvCode(t, tt.code, err)
			e.requireUntouched()
		})
	}
}

func TestJoinGroup_DependencyFails(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mode    int32
		breakIt func(e *groupEnv)
	}{
		{"user service", 0, func(e *groupEnv) { e.users.err = errEnvDown }},
		{"group lookup", 0, func(e *groupEnv) { e.db.fail["TakeGroup"] = errEnvDown }},
		{"member lookup", 0, func(e *groupEnv) { e.db.fail["TakeGroupMember"] = errEnvDown }},
		{"write member", constant.Directly, func(e *groupEnv) { e.db.fail["CreateGroup"] = errEnvDown }},
		{"write application", 0, func(e *groupEnv) { e.db.fail["CreateGroupRequest"] = errEnvDown }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).NeedVerification = tt.mode
			tt.breakIt(e)
			_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
			require.ErrorIs(t, err, errEnvDown)
			e.requireUntouched()
		})
	}
}

// KNOWN ISSUE, current behavior. JoinGroup does not check that the joining user (InviterUserID) is the operator, and
// /group/join_group passes it on unchecked. Any user can put anybody into a group that is open to everyone, or apply
// in the name of somebody else. It should answer ErrNoPermission unless the operator is that user or an app admin.
func TestKnownIssue_JoinGroupInTheNameOfSomebodyElse(t *testing.T) {
	t.Run("becomes a member", func(t *testing.T) {
		e := newGroupEnv(t)
		e.db.group(envGroup).NeedVerification = constant.Directly
		_, err := e.s.JoinGroup(asUser("stranger2"), envJoinReq())
		require.NoError(t, err)
		require.NotNil(t, e.db.member(envGroup, "stranger1"))
	})
	t.Run("applies", func(t *testing.T) {
		e := newGroupEnv(t)
		_, err := e.s.JoinGroup(asUser("stranger2"), envJoinReq())
		require.NoError(t, err)
		require.NotNil(t, e.db.request(envGroup, "stranger1"))
	})
}

// KNOWN ISSUE, current behavior. The join source is lost when a user joins without verification, it should be stored
// as it is for a user who applies first.
func TestKnownIssue_DirectJoinLosesJoinSource(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).NeedVerification = constant.Directly
	_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
	require.NoError(t, err)
	require.Zero(t, e.db.member(envGroup, "stranger1").JoinSource) // should be JoinByQRCode
}

// envConversationFailures are the steps which prepare the conversation of a new member.
var envConversationFailures = map[string]func(e *groupEnv, err error){
	"create conversation": func(e *groupEnv, err error) { e.conv.createErr = err },
	"min seq":             func(e *groupEnv, err error) { e.msg.minSeqErr = err },
	"reset max seq":       func(e *groupEnv, err error) { e.conv.maxSeqErr = err },
}

func TestJoinGroup_ConversationFailureUndoesTheJoin(t *testing.T) {
	for name, breakIt := range envConversationFailures {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.db.group(envGroup).NeedVerification = constant.Directly
			breakIt(e, errEnvDown)
			_, err := e.s.JoinGroup(asUser("stranger1"), envJoinReq())
			require.ErrorIs(t, err, errEnvDown)
			require.Nil(t, e.db.member(envGroup, "stranger1"))
			require.Empty(t, e.notices())
			switch name {
			case "create conversation": // it may have been created, he must not read what comes later
				require.Equal(t, map[string]int64{"stranger1": 100}, e.conv.maxSeqs)
			case "min seq": // raising the limit would show a former member what was sent while he was away
				require.Empty(t, e.conv.maxSeqs)
			}
			breakIt(e, nil)
			_, err = e.s.JoinGroup(asUser("stranger1"), envJoinReq())
			require.NoError(t, err)
			require.NotNil(t, e.db.member(envGroup, "stranger1"))
			require.Equal(t, map[string]int64{"stranger1": 0}, e.conv.maxSeqs)
			require.Equal(t, []int32{constant.MemberEnterNotification}, noticeTypes(e.notices()))
		})
	}
}

// The request that failed may have been cancelled, the member must be removed all the same.
func TestJoinGroup_UndoesTheJoinAfterCancellation(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).NeedVerification = constant.Directly
	ctx, cancel := context.WithCancel(asUser("stranger1"))
	e.conv.createErr = errEnvDown
	e.conv.onCreate = cancel
	_, err := e.s.JoinGroup(ctx, envJoinReq())
	require.ErrorIs(t, err, errEnvDown)
	require.Nil(t, e.db.member(envGroup, "stranger1"))
	require.Equal(t, map[string]int64{"stranger1": 100}, e.conv.maxSeqs)
}

func TestGroupApplicationResponse_ConversationFailureCanBeRetried(t *testing.T) {
	for name, breakIt := range envConversationFailures {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.addRequest("stranger1", model.GroupRequest{})
			req := &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: constant.GroupResponseAgree, HandledMsg: "ok"}
			breakIt(e, errEnvDown)
			_, err := e.s.GroupApplicationResponse(asUser("owner"), req)
			require.ErrorIs(t, err, errEnvDown)
			require.Nil(t, e.db.member(envGroup, "stranger1"))
			require.Zero(t, e.db.request(envGroup, "stranger1").HandleResult)
			require.Empty(t, e.notices())
			breakIt(e, nil)
			_, err = e.s.GroupApplicationResponse(asUser("owner"), req)
			require.NoError(t, err)
			require.NotNil(t, e.db.member(envGroup, "stranger1"))
			require.EqualValues(t, constant.GroupResponseAgree, e.db.request(envGroup, "stranger1").HandleResult)
		})
	}
}

func TestGroupApplicationResponse_Agree(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("stranger1", model.GroupRequest{ReqMsg: "hi", JoinSource: constant.JoinBySearch})
	_, err := e.s.GroupApplicationResponse(asUser("admin1"), &pbgroup.GroupApplicationResponseReq{
		GroupID: envGroup, FromUserID: "stranger1", HandleResult: constant.GroupResponseAgree, HandledMsg: "welcome"})
	require.NoError(t, err)
	m := e.db.member(envGroup, "stranger1")
	require.NotNil(t, m)
	require.EqualValues(t, constant.GroupOrdinaryUsers, m.RoleLevel)
	require.EqualValues(t, constant.JoinBySearch, m.JoinSource)
	require.Equal(t, "admin1", m.OperatorUserID)
	require.Empty(t, m.InviterUserID)
	r := e.db.request(envGroup, "stranger1")
	require.EqualValues(t, constant.GroupResponseAgree, r.HandleResult)
	require.Equal(t, "welcome", r.HandledMsg)
	require.EqualValues(t, 101, e.msg.minSeqs["stranger1"])
	require.Equal(t, map[string]int64{"stranger1": 0}, e.conv.maxSeqs)

	sent := e.notices()
	require.Equal(t, []string{"owner", "admin1", "admin2", "stranger1"}, noticeReceivers(sent, constant.GroupApplicationAcceptedNotification))
	require.Equal(t, []string{envGroup}, noticeReceivers(sent, constant.MemberEnterNotification))
	require.Len(t, sent, 5)
	var tips sdkws.GroupApplicationAcceptedTips
	sent[0].decode(t, &tips)
	require.Equal(t, "welcome", tips.HandleMsg)
	require.Equal(t, "admin1", tips.OpUser.UserID)
	require.Equal(t, "stranger1", tips.Request.UserInfo.UserID)
	require.EqualValues(t, constant.GroupResponseAgree, tips.Request.HandleResult)
}

func TestGroupApplicationResponse_AgreeToInvitation(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("stranger1", model.GroupRequest{JoinSource: constant.JoinByInvitation, InviterUserID: "member1"})
	_, err := e.s.GroupApplicationResponse(asUser("owner"), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: constant.GroupResponseAgree})
	require.NoError(t, err)
	require.Equal(t, "member1", e.db.member(envGroup, "stranger1").InviterUserID)
	sent := e.notices()
	require.Len(t, sent, 5)
	require.EqualValues(t, constant.MemberInvitedNotification, sent[4].Type)
	var tips sdkws.MemberInvitedTips
	sent[4].decode(t, &tips)
	require.Equal(t, "owner", tips.OpUser.UserID)
	require.Equal(t, "member1", tips.InviterUser.UserID)
	require.Equal(t, "stranger1", tips.InvitedUserList[0].UserID)
}

func TestGroupApplicationResponse_Refuse(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("stranger1", model.GroupRequest{})
	_, err := e.s.GroupApplicationResponse(asUser("owner"), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: constant.GroupResponseRefuse, HandledMsg: "no"})
	require.NoError(t, err)
	require.Nil(t, e.db.member(envGroup, "stranger1"))
	require.EqualValues(t, constant.GroupResponseRefuse, e.db.request(envGroup, "stranger1").HandleResult)
	require.Empty(t, e.conv.created)
	sent := e.notices()
	require.Len(t, sent, 4)
	require.Equal(t, []string{"owner", "admin1", "admin2", "stranger1"}, noticeReceivers(sent, constant.GroupApplicationRejectedNotification))
	var tips sdkws.GroupApplicationRejectedTips
	sent[3].decode(t, &tips)
	require.Equal(t, "no", tips.HandleMsg)
	require.EqualValues(t, applicantReceiver, tips.ReceiverAs)
}

// The applicant was invited by somebody else in the meantime: the application is closed, he is not added twice.
func TestGroupApplicationResponse_ApplicantIsAlreadyAMember(t *testing.T) {
	e := newGroupEnv(t)
	e.addRequest("member1", model.GroupRequest{})
	_, err := e.s.GroupApplicationResponse(asUser("owner"), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "member1", HandleResult: constant.GroupResponseAgree})
	require.NoError(t, err)
	require.Len(t, e.db.userIDs(envGroup), 5)
	require.EqualValues(t, constant.GroupResponseAgree, e.db.request(envGroup, "member1").HandleResult)
	require.Empty(t, e.conv.maxSeqs)
	for _, n := range e.notices() {
		require.EqualValues(t, constant.GroupApplicationAcceptedNotification, n.Type)
	}
}

func TestGroupApplicationResponse_RejectsInvalidRequest(t *testing.T) {
	for _, tt := range []struct {
		name   string
		from   string
		group  string
		result int32
		code   int
	}{
		{"result 0", "stranger1", envGroup, 0, codeArgs},
		{"result 2", "stranger1", envGroup, 2, codeArgs},
		{"unknown group", "stranger1", "nope", 1, codeNotFound},
		{"no application", "stranger2", envGroup, 1, codeNotFound},
		{"accepted before", "accepted", envGroup, -1, codeHandled},
		{"refused before", "refused", envGroup, 1, codeHandled},
		{"applicant does not exist any more", "deleted", envGroup, 1, codeNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.addRequest("stranger1", model.GroupRequest{})
			e.addRequest("deleted", model.GroupRequest{})
			e.addRequest("accepted", model.GroupRequest{HandleResult: constant.GroupResponseAgree})
			e.addRequest("refused", model.GroupRequest{HandleResult: constant.GroupResponseRefuse})
			_, err := e.s.GroupApplicationResponse(asUser(envAdmin), &pbgroup.GroupApplicationResponseReq{GroupID: tt.group, FromUserID: tt.from, HandleResult: tt.result})
			requireEnvCode(t, tt.code, err)
			e.requireUntouched()
		})
	}
}

func TestGroupApplicationResponse_DependencyFails(t *testing.T) {
	for name, breakIt := range map[string]func(e *groupEnv){
		"operator lookup":    func(e *groupEnv) { e.db.fail["TakeGroupMember"] = errEnvDown },
		"applicant lookup":   func(e *groupEnv) { e.db.fail["TakeGroupMember"] = errEnvDown; e.db.failAt["TakeGroupMember"] = 2 },
		"group lookup":       func(e *groupEnv) { e.db.fail["TakeGroup"] = errEnvDown },
		"application lookup": func(e *groupEnv) { e.db.fail["TakeGroupRequest"] = errEnvDown },
		"user service":       func(e *groupEnv) { e.users.err = errEnvDown },
		"write":              func(e *groupEnv) { e.db.fail["HandlerGroupRequest"] = errEnvDown },
	} {
		t.Run(name, func(t *testing.T) {
			e := newGroupEnv(t)
			e.addRequest("stranger1", model.GroupRequest{})
			breakIt(e)
			_, err := e.s.GroupApplicationResponse(asUser("owner"), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: 1})
			require.ErrorIs(t, err, errEnvDown)
			e.requireUntouched()
		})
	}
}

// Nobody can be added to a dismissed group, but its open applications can still be refused.
func TestGroupApplicationResponse_DismissedGroup(t *testing.T) {
	e := newGroupEnv(t)
	e.db.group(envGroup).Status = constant.GroupStatusDismissed
	e.addRequest("stranger1", model.GroupRequest{})
	req := &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: constant.GroupResponseAgree}
	_, err := e.s.GroupApplicationResponse(asUser("owner"), req)
	requireEnvCode(t, codeDismissed, err)
	require.Nil(t, e.db.member(envGroup, "stranger1"))
	e.requireUntouched()

	req.HandleResult = constant.GroupResponseRefuse
	_, err = e.s.GroupApplicationResponse(asUser("owner"), req)
	require.NoError(t, err)
	require.EqualValues(t, constant.GroupResponseRefuse, e.db.request(envGroup, "stranger1").HandleResult)
}

// KNOWN ISSUE, current behavior. The same tips are queued for every receiver and ReceiverAs is overwritten in between,
// so the owner and the admins are told they are the applicant (0) when the queue is behind. They should get 1.
func TestKnownIssue_ApplicationAnswerTellsAdminsTheyAreTheApplicant(t *testing.T) {
	for result, contentType := range map[int32]int32{
		constant.GroupResponseAgree:  constant.GroupApplicationAcceptedNotification,
		constant.GroupResponseRefuse: constant.GroupApplicationRejectedNotification,
	} {
		t.Run(fmt.Sprint(result), func(t *testing.T) {
			e := newGroupEnv(t)
			e.addRequest("stranger1", model.GroupRequest{})
			_, err := e.s.GroupApplicationResponse(asUser("owner"), &pbgroup.GroupApplicationResponseReq{GroupID: envGroup, FromUserID: "stranger1", HandleResult: result})
			require.NoError(t, err)
			for _, n := range e.notices() {
				if n.Type == contentType {
					var tips sdkws.GroupApplicationAcceptedTips
					n.decode(t, &tips)
					require.EqualValues(t, applicantReceiver, tips.ReceiverAs, n.RecvID)
				}
			}
		})
	}
}
