package convert

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/notification/common_user"
	"github.com/openimsdk/protocol/constant"
	pbconversation "github.com/openimsdk/protocol/conversation"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
)

const convertMilli = int64(1700000000123)

var (
	convertTime    = time.UnixMilli(convertMilli)
	errConvertStub = errors.New("user service is down")
)

func convertUser(id string) *sdkws.UserInfo {
	return &sdkws.UserInfo{UserID: id, Nickname: "nick-" + id, FaceURL: "face-" + id, Ex: "ex-" + id}
}

// convertUsers knows every user except "deleted" and records the last lookup.
func convertUsers(asked *[]string) func(context.Context, []string) (map[string]*sdkws.UserInfo, error) {
	return func(_ context.Context, ids []string) (map[string]*sdkws.UserInfo, error) {
		*asked = ids
		res := map[string]*sdkws.UserInfo{}
		for _, id := range ids {
			if id != "deleted" {
				res[id] = convertUser(id)
			}
		}
		return res, nil
	}
}

func convertUsersFail(context.Context, []string) (map[string]*sdkws.UserInfo, error) {
	return nil, errConvertStub
}

func TestTokenMapConversion(t *testing.T) {
	db, pb := map[string]int{"t1": 1, "t2": 0, "t3": -1}, map[string]int32{"t1": 1, "t2": 0, "t3": -1}
	require.Equal(t, pb, TokenMapDB2Pb(db))
	require.Equal(t, db, TokenMapPb2DB(pb))
	require.Nil(t, TokenMapDB2Pb(nil))
	require.Nil(t, TokenMapPb2DB(nil))
	require.Equal(t, map[string]int32{}, TokenMapDB2Pb(map[string]int{}))
	require.Equal(t, map[string]int{}, TokenMapPb2DB(map[string]int32{}))
}

func TestConversationConversion(t *testing.T) {
	db := model.Conversation{
		OwnerUserID: "alice", ConversationID: "si_alice_bob", ConversationType: 1, UserID: "bob", GroupID: "g1", RecvMsgOpt: 2, IsPinned: true, IsPrivateChat: true,
		BurnDuration: 30, GroupAtType: 1, AttachedInfo: "info", Ex: "ex", MaxSeq: 9, MinSeq: 3, IsMsgDestruct: true, MsgDestructTime: 60,
	}
	pb := &pbconversation.Conversation{
		OwnerUserID: "alice", ConversationID: "si_alice_bob", ConversationType: 1, UserID: "bob", GroupID: "g1", RecvMsgOpt: 2, IsPinned: true, IsPrivateChat: true,
		BurnDuration: 30, GroupAtType: 1, AttachedInfo: "info", Ex: "ex", MaxSeq: 9, MinSeq: 3, IsMsgDestruct: true, MsgDestructTime: 60,
	}
	require.Equal(t, &db, ConversationPb2DB(pb))
	require.Equal(t, []*model.Conversation{&db, {}}, ConversationsPb2DB([]*pbconversation.Conversation{pb, {}}))

	db.CreateTime, db.LatestMsgDestructTime = convertTime, convertTime
	pb.LatestMsgDestructTime = convertMilli
	require.Equal(t, pb, ConversationDB2Pb(&db))
	require.Equal(t, []*pbconversation.Conversation{pb, {OwnerUserID: "bob"}},
		ConversationsDB2Pb([]*model.Conversation{&db, {OwnerUserID: "bob", LatestMsgDestructTime: time.UnixMilli(0)}}))
	require.Empty(t, ConversationsDB2Pb(nil))
	require.Empty(t, ConversationsPb2DB(nil))
}

func TestConversationPb2DB_KeepsDestructTime(t *testing.T) {
	pb := &pbconversation.Conversation{LatestMsgDestructTime: convertMilli}
	require.Equal(t, convertTime, ConversationPb2DB(pb).LatestMsgDestructTime)
	require.Equal(t, convertTime, ConversationsPb2DB([]*pbconversation.Conversation{pb})[0].LatestMsgDestructTime)
}

func convertFriend() *model.Friend {
	return &model.Friend{OwnerUserID: "alice", FriendUserID: "bob", Remark: "bobby", CreateTime: convertTime, AddSource: 3, OperatorUserID: "op", Ex: "friend-ex", IsPinned: true}
}

func TestFriendsDB2Pb(t *testing.T) {
	var asked []string
	got, err := FriendsDB2Pb(context.Background(), []*model.Friend{convertFriend(), {OwnerUserID: "alice", FriendUserID: "carol", CreateTime: convertTime}}, convertUsers(&asked))
	require.NoError(t, err)
	require.Equal(t, []string{"bob", "carol"}, asked)
	require.Equal(t, []*sdkws.FriendInfo{
		{OwnerUserID: "alice", Remark: "bobby", CreateTime: convertTime.Unix(), AddSource: 3, OperatorUserID: "op", Ex: "friend-ex", IsPinned: true, FriendUser: convertUser("bob")},
		{OwnerUserID: "alice", CreateTime: convertTime.Unix(), FriendUser: convertUser("carol")},
	}, got, "the ex of the friendship and the ex of the user are different things")

	got, err = FriendsDB2Pb(context.Background(), nil, convertUsersFail)
	require.NoError(t, err, "nothing to look up")
	require.Empty(t, got)
	_, err = FriendsDB2Pb(context.Background(), []*model.Friend{convertFriend()}, convertUsersFail)
	require.ErrorIs(t, err, errConvertStub)
}

func TestFriendDB2Pb(t *testing.T) {
	var asked []string
	got, err := FriendDB2Pb(context.Background(), convertFriend(), convertUsers(&asked))
	require.NoError(t, err)
	require.Equal(t, []string{"bob"}, asked)
	require.Equal(t, convertUser("bob"), got.FriendUser)
	require.Equal(t, convertTime.Unix(), got.CreateTime)
	_, err = FriendDB2Pb(context.Background(), &model.Friend{FriendUserID: "deleted"}, convertUsers(&asked))
	require.ErrorContains(t, err, "deleted")
	_, err = FriendDB2Pb(context.Background(), convertFriend(), convertUsersFail)
	require.ErrorIs(t, err, errConvertStub)
}

func TestFriendDB2Pb_KeepsAllFields(t *testing.T) {
	var asked []string
	got, err := FriendDB2Pb(context.Background(), convertFriend(), convertUsers(&asked))
	require.NoError(t, err)
	require.Equal(t, &sdkws.FriendInfo{
		OwnerUserID: "alice", Remark: "bobby", CreateTime: convertTime.Unix(), AddSource: 3, OperatorUserID: "op", Ex: "friend-ex", IsPinned: true, FriendUser: convertUser("bob"),
	}, got)
}

func TestFriendPb2DB(t *testing.T) {
	got := FriendPb2DB(&sdkws.FriendInfo{
		OwnerUserID: "alice", Remark: "bobby", CreateTime: 1700000000, AddSource: 3, OperatorUserID: "op", Ex: "friend-ex", IsPinned: true, FriendUser: convertUser("bob"),
	})
	require.EqualValues(t, 1700000000, got.CreateTime.Unix())
	want := convertFriend()
	want.CreateTime = got.CreateTime
	require.Equal(t, want, got)
}

func TestFriendOnlyDB2PbOnly(t *testing.T) {
	require.Equal(t, []*relation.FriendInfoOnly{{
		OwnerUserID: "alice", FriendUserID: "bob", Remark: "bobby", CreateTime: convertMilli, AddSource: 3, OperatorUserID: "op", Ex: "friend-ex", IsPinned: true,
	}}, FriendOnlyDB2PbOnly([]*model.Friend{convertFriend()}))
	require.Empty(t, FriendOnlyDB2PbOnly(nil))
}

func TestFriendPb2DBMap(t *testing.T) {
	require.Nil(t, FriendPb2DBMap(nil))
	require.Equal(t, map[string]any{}, FriendPb2DBMap(&sdkws.FriendInfo{}))
	require.Equal(t, map[string]any{}, FriendPb2DBMap(&sdkws.FriendInfo{FriendUser: &sdkws.UserInfo{}}))
	require.Equal(t, map[string]any{"friend_user_id": "bob", "nickname": "nick-bob", "face_url": "face-bob", "ex": "ex-bob", "create_time": int64(5)},
		FriendPb2DBMap(&sdkws.FriendInfo{FriendUser: convertUser("bob"), CreateTime: 5}))
}

func convertCommonUsers(_ context.Context, ids []string) (map[string]common_user.CommonUser, error) {
	res := map[string]common_user.CommonUser{}
	for _, id := range ids {
		if id != "deleted" {
			res[id] = convertUser(id)
		}
	}
	return res, nil
}

func TestFriendRequestDB2Pb(t *testing.T) {
	db := &model.FriendRequest{
		FromUserID: "alice", ToUserID: "bob", HandleResult: 1, ReqMsg: "hi", CreateTime: convertTime, HandlerUserID: "bob", HandleMsg: "ok", HandleTime: convertTime.Add(time.Second), Ex: "ex",
	}
	got, err := FriendRequestDB2Pb(context.Background(), []*model.FriendRequest{db}, convertCommonUsers)
	require.NoError(t, err)
	require.Equal(t, []*sdkws.FriendRequest{{
		FromUserID: "alice", FromNickname: "nick-alice", FromFaceURL: "face-alice", ToUserID: "bob", ToNickname: "nick-bob", ToFaceURL: "face-bob",
		HandleResult: 1, ReqMsg: "hi", CreateTime: convertMilli, HandlerUserID: "bob", HandleMsg: "ok", HandleTime: convertMilli + 1000, Ex: "ex",
	}}, got)

	fail := func(context.Context, []string) (map[string]common_user.CommonUser, error) { return nil, errConvertStub }
	got, err = FriendRequestDB2Pb(context.Background(), nil, fail)
	require.NoError(t, err)
	require.Empty(t, got)
	_, err = FriendRequestDB2Pb(context.Background(), []*model.FriendRequest{db}, fail)
	require.ErrorIs(t, err, errConvertStub)
}

func TestBlackDB2Pb(t *testing.T) {
	var asked []string
	black := &model.Black{OwnerUserID: "alice", BlockUserID: "bob", CreateTime: convertTime, AddSource: 3, OperatorUserID: "op", Ex: "black-ex"}
	got, err := BlackDB2Pb(context.Background(), []*model.Black{black}, convertUsers(&asked))
	require.NoError(t, err)
	require.Equal(t, []string{"bob"}, asked)
	require.Equal(t, []*sdkws.BlackInfo{{
		OwnerUserID: "alice", CreateTime: convertTime.Unix(), AddSource: 3, OperatorUserID: "op", Ex: "black-ex",
		BlackUserInfo: &sdkws.PublicUserInfo{UserID: "bob", Nickname: "nick-bob", FaceURL: "face-bob", Ex: "ex-bob"},
	}}, got)
	got, err = BlackDB2Pb(context.Background(), nil, convertUsersFail)
	require.NoError(t, err)
	require.Empty(t, got)
	_, err = BlackDB2Pb(context.Background(), []*model.Black{black}, convertUsersFail)
	require.ErrorIs(t, err, errConvertStub)
}

// The user service leaves out users it does not know. They keep their entry, with only the user ID.
func TestMissingUserKeepsItsEntry(t *testing.T) {
	var asked []string
	ctx := context.Background()
	friends, err := FriendsDB2Pb(ctx, []*model.Friend{{FriendUserID: "deleted", Remark: "old friend", CreateTime: convertTime}, {FriendUserID: "bob", CreateTime: convertTime}}, convertUsers(&asked))
	require.NoError(t, err)
	require.Equal(t, []*sdkws.FriendInfo{
		{Remark: "old friend", CreateTime: convertTime.Unix(), FriendUser: &sdkws.UserInfo{UserID: "deleted"}},
		{CreateTime: convertTime.Unix(), FriendUser: convertUser("bob")},
	}, friends)

	blacks, err := BlackDB2Pb(ctx, []*model.Black{{BlockUserID: "deleted", CreateTime: convertTime}}, convertUsers(&asked))
	require.NoError(t, err)
	require.Equal(t, []*sdkws.BlackInfo{{CreateTime: convertTime.Unix(), BlackUserInfo: &sdkws.PublicUserInfo{UserID: "deleted"}}}, blacks)

	requests, err := FriendRequestDB2Pb(ctx, []*model.FriendRequest{{FromUserID: "deleted", ToUserID: "bob"}, {FromUserID: "bob", ToUserID: "deleted"}}, convertCommonUsers)
	require.NoError(t, err)
	require.Len(t, requests, 2)
	require.Equal(t, []string{"deleted", "", "bob", "nick-bob"}, []string{requests[0].FromUserID, requests[0].FromNickname, requests[0].ToUserID, requests[0].ToNickname})
	require.Equal(t, []string{"bob", "nick-bob", "deleted", ""}, []string{requests[1].FromUserID, requests[1].FromNickname, requests[1].ToUserID, requests[1].ToNickname})
}

func TestGroupConversion(t *testing.T) {
	db := &model.Group{
		GroupID: "g1", GroupName: "team", Notification: "note", Introduction: "intro", FaceURL: "face", CreateTime: convertTime, Ex: "ex", Status: 1, CreatorUserID: "alice",
		GroupType: 2, NeedVerification: 1, LookMemberInfo: 1, ApplyMemberFriend: 1, NotificationUpdateTime: convertTime.Add(time.Second), NotificationUserID: "bob",
	}
	pb := &sdkws.GroupInfo{
		GroupID: "g1", GroupName: "team", Notification: "note", Introduction: "intro", FaceURL: "face", CreateTime: convertMilli, Ex: "ex", Status: 1, CreatorUserID: "alice",
		GroupType: 2, NeedVerification: 1, LookMemberInfo: 1, ApplyMemberFriend: 1, NotificationUpdateTime: convertMilli + 1000, NotificationUserID: "bob",
		OwnerUserID: "alice", MemberCount: 3,
	}
	require.Equal(t, pb, Db2PbGroupInfo(db, "alice", 3))
	require.Equal(t, &pbgroup.CMSGroup{GroupInfo: pb, GroupOwnerUserID: "alice", GroupOwnerUserName: "Alice"}, Db2PbCMSGroup(db, "alice", "Alice", 3))
	require.Equal(t, &pbgroup.GroupAbstractInfo{GroupID: "g1", GroupMemberNumber: 3, GroupMemberListHash: 7}, Db2PbGroupAbstractInfo("g1", 3, 7))

	created := Pb2DBGroupInfo(pb)
	require.WithinDuration(t, time.Now(), created.CreateTime, time.Minute, "a group is created now, whatever the client says")
	created.CreateTime = db.CreateTime
	require.Equal(t, db, created)
}

func TestGroupMemberConversion(t *testing.T) {
	require.Equal(t, &sdkws.GroupMemberFullInfo{
		GroupID: "g1", UserID: "bob", RoleLevel: 60, JoinTime: convertMilli, Nickname: "nick", FaceURL: "face", JoinSource: 2, OperatorUserID: "op", Ex: "ex",
		MuteEndTime: convertMilli + 1000, InviterUserID: "alice",
	}, Db2PbGroupMember(&model.GroupMember{
		GroupID: "g1", UserID: "bob", RoleLevel: 60, JoinTime: convertTime, Nickname: "nick", FaceURL: "face", JoinSource: 2, OperatorUserID: "op", Ex: "ex",
		MuteEndTime: convertTime.Add(time.Second), InviterUserID: "alice",
	}))
}

func TestGroupRequestConversion(t *testing.T) {
	db := &model.GroupRequest{
		UserID: "bob", GroupID: "g1", HandleResult: 1, ReqMsg: "hi", HandledMsg: "ok", ReqTime: convertTime, HandleUserID: "alice", HandledTime: convertTime.Add(time.Second),
		JoinSource: 2, InviterUserID: "carol", Ex: "ex",
	}
	group := &sdkws.GroupInfo{GroupID: "g1"}
	want := &sdkws.GroupRequest{
		UserInfo: &sdkws.PublicUserInfo{UserID: "bob", Nickname: "nick-bob", FaceURL: "face-bob", Ex: "ex-bob"}, GroupInfo: group,
		HandleResult: 1, ReqMsg: "hi", HandleMsg: "ok", ReqTime: convertMilli, HandleUserID: "alice", HandleTime: convertMilli + 1000, Ex: "ex", JoinSource: 2, InviterUserID: "carol",
	}
	require.Equal(t, want, Db2PbGroupRequest(db, convertUser("bob"), group))
	want.UserInfo, want.GroupInfo = nil, nil
	require.Equal(t, want, Db2PbGroupRequest(db, nil, nil))

	handled := Pb2DbGroupRequest(&pbgroup.GroupApplicationResponseReq{GroupID: "g1", FromUserID: "bob", HandledMsg: "no", HandleResult: -1}, "alice")
	require.WithinDuration(t, time.Now(), handled.HandledTime, time.Minute)
	handled.HandledTime = time.Time{}
	require.Equal(t, &model.GroupRequest{UserID: "bob", GroupID: "g1", HandleResult: -1, HandledMsg: "no", HandleUserID: "alice"}, handled)
}

func TestMsgConversion(t *testing.T) {
	pb := &sdkws.MsgData{
		SendID: "alice", RecvID: "bob", GroupID: "g1", ClientMsgID: "c", ServerMsgID: "s", SenderPlatformID: 1, SenderNickname: "nick", SenderFaceURL: "face",
		SessionType: constant.SingleChatType, MsgFrom: 100, ContentType: 101, Content: []byte(`{"text":"h\u00e9llo"}`), Seq: 7, SendTime: 8, CreateTime: 9, Status: 2,
		Options: map[string]bool{"history": false}, AtUserIDList: []string{"bob"}, AttachedInfo: "info", Ex: "ex",
		OfflinePushInfo: &sdkws.OfflinePushInfo{Title: "t", Desc: "d", Ex: "e", IOSPushSound: "default", IOSBadgeCount: true},
	}
	db := &model.MsgDataModel{
		SendID: "alice", RecvID: "bob", GroupID: "g1", ClientMsgID: "c", ServerMsgID: "s", SenderPlatformID: 1, SenderNickname: "nick", SenderFaceURL: "face",
		SessionType: constant.SingleChatType, MsgFrom: 100, ContentType: 101, Content: `{"text":"h\u00e9llo"}`, Seq: 7, SendTime: 8, CreateTime: 9, Status: 2,
		Options: map[string]bool{"history": false}, AtUserIDList: []string{"bob"}, AttachedInfo: "info", Ex: "ex",
		OfflinePush: &model.OfflinePushModel{Title: "t", Desc: "d", Ex: "e", IOSPushSound: "default", IOSBadgeCount: true},
	}
	require.Equal(t, db, MsgPb2DB(pb))
	require.Equal(t, pb, MsgDB2Pb(db))
	require.Nil(t, MsgPb2DB(nil))
	require.Nil(t, MsgDB2Pb(nil))
	require.Nil(t, MsgPb2DB(&sdkws.MsgData{}).OfflinePush)
	require.Nil(t, MsgDB2Pb(&model.MsgDataModel{}).OfflinePushInfo)

	for sessionType, read := range map[int32]bool{constant.SingleChatType: true, constant.ReadGroupChatType: false, constant.NotificationChatType: false} {
		require.Equal(t, read, MsgDB2Pb(&model.MsgDataModel{SessionType: sessionType, IsRead: true}).IsRead, "session type %d", sessionType)
	}
}

func TestUserConversion(t *testing.T) {
	db := &model.User{UserID: "alice", Nickname: "nick", FaceURL: "face", Ex: "ex", CreateTime: convertTime, AppMangerLevel: 2, GlobalRecvMsgOpt: 1}
	pb := &sdkws.UserInfo{UserID: "alice", Nickname: "nick", FaceURL: "face", Ex: "ex", CreateTime: convertMilli, AppMangerLevel: 2, GlobalRecvMsgOpt: 1}
	require.Equal(t, pb, UserDB2Pb(db))
	require.Equal(t, db, UserPb2DB(pb))
	require.Equal(t, []*sdkws.UserInfo{pb}, UsersDB2Pb([]*model.User{db}))
	require.Empty(t, UsersDB2Pb(nil))
}

func TestUserUpdateMaps(t *testing.T) {
	require.Nil(t, UserPb2DBMap(nil))
	require.Equal(t, map[string]any{}, UserPb2DBMap(&sdkws.UserInfo{UserID: "alice"}), "empty values are not an update")
	require.Equal(t, map[string]any{"nickname": "n"}, UserPb2DBMap(&sdkws.UserInfo{Nickname: "n"}))

	require.Nil(t, UserPb2DBMapEx(nil))
	require.Equal(t, map[string]any{}, UserPb2DBMapEx(&sdkws.UserInfoWithEx{UserID: "alice"}))
	require.Equal(t, map[string]any{"nickname": "", "face_url": "f", "ex": "", "global_recv_msg_opt": int32(0)}, UserPb2DBMapEx(&sdkws.UserInfoWithEx{
		Nickname: wrapperspb.String(""), FaceURL: wrapperspb.String("f"), Ex: wrapperspb.String(""), GlobalRecvMsgOpt: wrapperspb.Int32(0),
	}), "a given empty value clears the field")
}

// UpdateUserInfo writes this map and users may call it for themselves, so they must not be able to raise their own level.
func TestUserPb2DBMap_NeverWritesTheLevel(t *testing.T) {
	require.Equal(t, map[string]any{}, UserPb2DBMap(&sdkws.UserInfo{AppMangerLevel: constant.AppAdmin}))
}
