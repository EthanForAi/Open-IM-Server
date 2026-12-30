package group

import (
	"context"
	"testing"

	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/mcontext"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/common"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/notification/common_user"
)

// roleDB knows the role of each user in each group and records role updates.
type roleDB struct {
	mockGroupDB
	roles   map[string]int32 // "group/user" -> role
	updated map[string]int32
}

func (r *roleDB) FindGroupMembers(_ context.Context, groupID string, userIDs []string) ([]*model.GroupMember, error) {
	var res []*model.GroupMember
	for _, userID := range userIDs {
		if role, ok := r.roles[groupID+"/"+userID]; ok {
			res = append(res, &model.GroupMember{GroupID: groupID, UserID: userID, RoleLevel: role})
		}
	}
	return res, nil
}

func (r *roleDB) UpdateGroupMembers(_ context.Context, updates []*common.BatchUpdateGroupMember) error {
	r.updated = make(map[string]int32)
	for _, u := range updates {
		if role, ok := u.Map["role_level"].(int32); ok {
			r.updated[u.GroupID+"/"+u.UserID] = role
		}
	}
	return nil
}

func (r *roleDB) GetGroupRoleLevelMemberIDs(context.Context, string, int32) ([]string, error) {
	return []string{"alice"}, nil
}

func setRole(groupID, userID string, role int32) *pbgroup.SetGroupMemberInfo {
	return &pbgroup.SetGroupMemberInfo{GroupID: groupID, UserID: userID, RoleLevel: wrapperspb.Int32(role)}
}

func setNickname(groupID, userID string) *pbgroup.SetGroupMemberInfo {
	return &pbgroup.SetGroupMemberInfo{GroupID: groupID, UserID: userID, Nickname: wrapperspb.String("new")}
}

func TestSetGroupMemberInfo_Role(t *testing.T) {
	const owner, admin, member = constant.GroupOwner, constant.GroupAdmin, constant.GroupOrdinaryUsers
	roles := map[string]int32{
		"g1/alice": owner, "g1/bob": member, "g1/carol": admin,
		"g2/alice": owner, "g2/bob": member, "g2/carol": member,
	}
	for _, tt := range []struct {
		name    string
		opUser  string
		members []*pbgroup.SetGroupMemberInfo
		updated map[string]int32 // nil: rejected
	}{
		{"owner promotes a member", "alice", []*pbgroup.SetGroupMemberInfo{setRole("g1", "bob", admin)}, map[string]int32{"g1/bob": admin}},
		{"owner promotes in two groups", "alice", []*pbgroup.SetGroupMemberInfo{setRole("g1", "bob", admin), setRole("g2", "bob", admin)},
			map[string]int32{"g1/bob": admin, "g2/bob": admin}},
		{"admin steps down", "carol", []*pbgroup.SetGroupMemberInfo{setRole("g1", "carol", member)}, map[string]int32{"g1/carol": member}},
		{"member renames self in two groups", "bob", []*pbgroup.SetGroupMemberInfo{setNickname("g1", "bob"), setNickname("g2", "bob")}, map[string]int32{}},
		{"member promotes self", "bob", []*pbgroup.SetGroupMemberInfo{setRole("g1", "bob", admin)}, nil},
		{"member hides the promotion behind another group", "bob", []*pbgroup.SetGroupMemberInfo{setNickname("g1", "bob"), setRole("g2", "bob", admin)}, nil},
		{"admin of one group promotes self in another", "carol", []*pbgroup.SetGroupMemberInfo{setRole("g1", "carol", admin), setRole("g2", "carol", admin)}, nil},
		{"owner changes own role behind another group", "alice", []*pbgroup.SetGroupMemberInfo{setNickname("g1", "alice"), setRole("g2", "alice", member)}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := &roleDB{roles: roles}
			s := &groupServer{db: db, config: &Config{}, webhookClient: webhook.NewWebhookClient(""), notification: &NotificationSender{
				db:     db,
				config: &Config{},
				getUsersInfo: func(_ context.Context, ids []string) ([]common_user.CommonUser, error) {
					var res []common_user.CommonUser
					for _, id := range ids {
						res = append(res, &sdkws.UserInfo{UserID: id})
					}
					return res, nil
				},
				NotificationSender: notification.NewNotificationSender(&config.Notification{}, notification.WithLocalSendMsg(
					func(context.Context, *msg.SendMsgReq) (*msg.SendMsgResp, error) { return &msg.SendMsgResp{}, nil })),
			}}
			_, err := s.SetGroupMemberInfo(mcontext.WithOpUserIDContext(context.Background(), tt.opUser), &pbgroup.SetGroupMemberInfoReq{Members: tt.members})
			if tt.updated == nil {
				require.Error(t, err)
				require.Nil(t, db.updated)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.updated, db.updated)
		})
	}
}
