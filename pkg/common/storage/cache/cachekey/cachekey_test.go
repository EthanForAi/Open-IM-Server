package cachekey

import (
	"testing"

	"github.com/openimsdk/protocol/constant"
	"github.com/stretchr/testify/require"
)

// Running servers share these keys, so changing one breaks rolling upgrades and cache deletion.
func TestKeyFormats(t *testing.T) {
	tests := map[string]string{
		GetBlackIDsKey("u"):                                     "BLACK_IDS:u",
		GetIsBlackIDsKey("other", "u"):                          "IS_BLACK:u:other",
		GetClientConfigKey(""):                                  "CLIENT_CONFIG",
		GetClientConfigKey("u"):                                 "CLIENT_CONFIG:u",
		GetConversationKey("u", "c"):                            "CONVERSATION:u:c",
		GetConversationIDsKey("u"):                              "CONVERSATION_IDS:u",
		GetNotNotifyConversationIDsKey("u"):                     "NOT_NOTIFY_CONVERSATION_IDS:u",
		GetPinnedConversationIDs("u"):                           "PINNED_CONVERSATION_IDS:u",
		GetSuperGroupRecvNotNotifyUserIDsKey("g"):               "SUPER_GROUP_RECV_MSG_NOT_NOTIFY_USER_IDS:g",
		GetSuperGroupRecvNotNotifyUserIDsHashKey("g"):           "SUPER_GROUP_RECV_MSG_NOT_NOTIFY_USER_IDS_HASH:g",
		GetRecvMsgOptKey("u", "c"):                              "RECV_MSG_OPT:u:c",
		GetConversationHasReadSeqKey("u", "c"):                  "CONVERSATION_HAS_READ_SEQ:u:c",
		GetConversationNotReceiveMessageUserIDsKey("c"):         "CONVERSATION_NOT_RECEIVE_MESSAGE_USER_IDS:c",
		GetUserConversationIDsHashKey("u"):                      "CONVERSATION_IDS_HASH:u",
		GetConversationUserMaxVersionKey("u"):                   "CONVERSATION_USER_MAX:u",
		GetFriendIDsKey("u"):                                    "FRIEND_IDS:u",
		GetTwoWayFriendsIDsKey("u"):                             "COMMON_FRIENDS_IDS:u",
		GetFriendKey("u", "f"):                                  "FRIEND_INFO:u:f",
		GetFriendMaxVersionKey("u"):                             "FRIEND_MAX_VERSION:u",
		GetIsFriendKey("f", "u"):                                "IS_FRIEND:f:u",
		GetGroupInfoKey("g"):                                    "GROUP_INFO:g",
		GetJoinedGroupsKey("u"):                                 "JOIN_GROUPS_KEY:u",
		GetGroupMembersHashKey("g"):                             "GROUP_MEMBERS_HASH2:g",
		GetGroupMemberIDsKey("g"):                               "GROUP_MEMBER_IDS:g",
		GetGroupMemberInfoKey("g", "u"):                         "GROUP_MEMBER_INFO:g:u",
		GetGroupMemberNumKey("g"):                               "GROUP_MEMBER_NUM_CACHE:g",
		GetGroupRoleLevelMemberIDsKey("g", 100):                 "GROUP_ROLE_LEVEL_MEMBER_IDS:g-100",
		GetGroupMemberMaxVersionKey("g"):                        "GROUP_MEMBER_MAX_VERSION:g",
		GetJoinGroupMaxVersionKey("u"):                          "GROUP_JOIN_MAX_VERSION:u",
		GetMsgCacheKey("c", 9007199254740993):                   "MSG_CACHE:c:9007199254740993",
		GetSendMsgKey("m"):                                      "SEND_MSG_FAILED_FLAG:m",
		GetMsgSeqKey("c", "m"):                                  "MSG_SEQ:c:m",
		GetOnlineKey("u"):                                       "ONLINE:u",
		GetObjectKey("minio", "n"):                              "OBJECT:minio:n",
		GetS3Key("minio", "n"):                                  "S3:minio:n",
		GetObjectImageInfoKey("k"):                              "MINIO:IMAGE:k",
		GetMinioImageThumbnailKey("k", "png", 10, 20):           "MINIO:THUMBNAIL:png:w10:h20:k",
		GetMallocSeqKey("c"):                                    "MALLOC_SEQ:c",
		GetMallocMinSeqKey("c"):                                 "MALLOC_MIN_SEQ:c",
		GetSeqUserMaxSeqKey("c", "u"):                           "SEQ_USER_MAX:c:u",
		GetSeqUserMinSeqKey("c", "u"):                           "SEQ_USER_MIN:c:u",
		GetSeqUserReadSeqKey("c", "u"):                          "SEQ_USER_READ:c:u",
		GetStreamMsgKey("c", "m"):                               "STREAM_MSG:c:m",
		GetFcmAccountTokenKey("u", 2):                           "FCM_TOKEN:u:2",
		GetUserBadgeUnreadCountSumKey("u"):                      "USER_BADGE_UNREAD_COUNT_SUM:u",
		GetGetuiTokenKey():                                      "GETUI_TOKEN",
		GetGetuiTaskIDKey():                                     "GETUI_TASK_ID",
		GetTokenKey("u", constant.IOSPlatformID):                "UID_PID_TOKEN_STATUS:u:IOS",
		GetTemporaryTokenKey("u", constant.IOSPlatformID, "tk"): "UID_PID_TOKEN_STATUS::TEMPORARY:u:IOS:tk",
		GetUserInfoKey("u"):                                     "USER_INFO:u",
		GetUserGlobalRecvMsgOptKey("u"):                         "USER_GLOBAL_RECV_MSG_OPT_KEY:u",
	}
	require.Len(t, tests, 51, "two builders returned the same key")
	for got, want := range tests {
		require.Equal(t, want, got)
	}
}

func TestGetAllPlatformTokenKey_CoversEveryPlatformOnce(t *testing.T) {
	keys := GetAllPlatformTokenKey("u:1") // a colon in the user ID must not break parsing
	require.Len(t, keys, len(constant.PlatformID2Name))
	for i, key := range keys {
		require.Equal(t, GetTokenKey("u:1", i+1), key)
		require.Equal(t, i+1, GetPlatformIDByTokenKey(key))
	}
}

func TestGetPlatformIDByTokenKey_UnknownPlatform(t *testing.T) {
	require.Zero(t, GetPlatformIDByTokenKey("UID_PID_TOKEN_STATUS:u:Fridge"))
	require.Zero(t, GetPlatformIDByTokenKey(""))
}

func TestGetOnlineKeyUserID_ReversesGetOnlineKey(t *testing.T) {
	for _, userID := range []string{"alice", "a:b", "ONLINE:x", ""} {
		require.Equal(t, userID, GetOnlineKeyUserID(GetOnlineKey(userID)))
	}
}

// "-" is common in IDs (UUIDs), so it cannot separate them: a wrong hit gives one user the role, friendship or block of
// another.
func TestPairKeys_DifferForIDsWithHyphens(t *testing.T) {
	for _, key := range []func(a, b string) string{GetGroupMemberInfoKey, GetFriendKey, GetIsFriendKey, GetIsBlackIDsKey} {
		require.NotEqual(t, key("a-b", "c"), key("a", "b-c"))
	}
}
