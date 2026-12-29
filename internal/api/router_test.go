package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/openimsdk/protocol/third"
	"github.com/openimsdk/tools/apiresp"
)

// apiRoutes lists every POST route that only passes the request on, and the RPC it must call.
var apiRoutes = map[string]string{
	"/user/user_register":                "user.user/userRegister",
	"/user/update_user_info":             "user.user/updateUserInfo",
	"/user/update_user_info_ex":          "user.user/updateUserInfoEx",
	"/user/set_global_msg_recv_opt":      "user.user/setGlobalRecvMessageOpt",
	"/user/get_users_info":               "user.user/getDesignateUsers",
	"/user/get_all_users_uid":            "user.user/getAllUserID",
	"/user/account_check":                "user.user/accountCheck",
	"/user/get_users":                    "user.user/getPaginationUsers",
	"/user/subscribe_users_status":       "user.user/subscribeOrCancelUsersStatus",
	"/user/get_users_status":             "user.user/getUserStatus",
	"/user/get_subscribe_users_status":   "user.user/getSubscribeUsersStatus",
	"/user/process_user_command_add":     "user.user/processUserCommandAdd",
	"/user/process_user_command_delete":  "user.user/processUserCommandDelete",
	"/user/process_user_command_update":  "user.user/processUserCommandUpdate",
	"/user/process_user_command_get":     "user.user/processUserCommandGet",
	"/user/process_user_command_get_all": "user.user/processUserCommandGetAll",
	"/user/add_notification_account":     "user.user/addNotificationAccount",
	"/user/update_notification_account":  "user.user/updateNotificationAccountInfo",
	"/user/search_notification_account":  "user.user/searchNotificationAccount",
	"/user/get_user_client_config":       "user.user/getUserClientConfig",
	"/user/set_user_client_config":       "user.user/setUserClientConfig",
	"/user/del_user_client_config":       "user.user/delUserClientConfig",
	"/user/page_user_client_config":      "user.user/pageUserClientConfig",
	"/statistics/user/register":          "user.user/userRegisterCount",

	"/friend/delete_friend":                  "relation.friend/deleteFriend",
	"/friend/get_friend_apply_list":          "relation.friend/getPaginationFriendsApplyTo",
	"/friend/get_designated_friend_apply":    "relation.friend/getDesignatedFriendsApply",
	"/friend/get_self_friend_apply_list":     "relation.friend/getPaginationFriendsApplyFrom",
	"/friend/get_friend_list":                "relation.friend/getPaginationFriends",
	"/friend/get_designated_friends":         "relation.friend/getDesignatedFriends",
	"/friend/add_friend":                     "relation.friend/applyToAddFriend",
	"/friend/add_friend_response":            "relation.friend/respondFriendApply",
	"/friend/set_friend_remark":              "relation.friend/setFriendRemark",
	"/friend/add_black":                      "relation.friend/addBlack",
	"/friend/get_black_list":                 "relation.friend/getPaginationBlacks",
	"/friend/get_specified_blacks":           "relation.friend/getSpecifiedBlacks",
	"/friend/remove_black":                   "relation.friend/removeBlack",
	"/friend/get_incremental_blacks":         "relation.friend/getIncrementalBlacks",
	"/friend/import_friend":                  "relation.friend/importFriends",
	"/friend/is_friend":                      "relation.friend/isFriend",
	"/friend/get_friend_id":                  "relation.friend/getFriendIDs",
	"/friend/get_specified_friends_info":     "relation.friend/getSpecifiedFriendsInfo",
	"/friend/update_friends":                 "relation.friend/updateFriends",
	"/friend/get_incremental_friends":        "relation.friend/getIncrementalFriends",
	"/friend/get_full_friend_user_ids":       "relation.friend/getFullFriendUserIDs",
	"/friend/get_self_unhandled_apply_count": "relation.friend/getSelfUnhandledApplyCount",

	"/group/create_group":                          "group.group/createGroup",
	"/group/set_group_info":                        "group.group/setGroupInfo",
	"/group/set_group_info_ex":                     "group.group/setGroupInfoEx",
	"/group/join_group":                            "group.group/joinGroup",
	"/group/quit_group":                            "group.group/quitGroup",
	"/group/group_application_response":            "group.group/groupApplicationResponse",
	"/group/transfer_group":                        "group.group/transferGroupOwner",
	"/group/get_recv_group_applicationList":        "group.group/getGroupApplicationList",
	"/group/get_user_req_group_applicationList":    "group.group/getUserReqApplicationList",
	"/group/get_group_users_req_application_list":  "group.group/getGroupUsersReqApplicationList",
	"/group/get_specified_user_group_request_info": "group.group/getSpecifiedUserGroupRequestInfo",
	"/group/get_groups_info":                       "group.group/getGroupsInfo",
	"/group/kick_group":                            "group.group/kickGroupMember",
	"/group/get_group_members_info":                "group.group/getGroupMembersInfo",
	"/group/get_group_member_list":                 "group.group/getGroupMemberList",
	"/group/invite_user_to_group":                  "group.group/inviteUserToGroup",
	"/group/get_joined_group_list":                 "group.group/getJoinedGroupList",
	"/group/dismiss_group":                         "group.group/dismissGroup",
	"/group/mute_group_member":                     "group.group/muteGroupMember",
	"/group/cancel_mute_group_member":              "group.group/cancelMuteGroupMember",
	"/group/mute_group":                            "group.group/muteGroup",
	"/group/cancel_mute_group":                     "group.group/cancelMuteGroup",
	"/group/set_group_member_info":                 "group.group/setGroupMemberInfo",
	"/group/get_group_abstract_info":               "group.group/getGroupAbstractInfo",
	"/group/get_groups":                            "group.group/getGroups",
	"/group/get_group_member_user_id":              "group.group/getGroupMemberUserIDs",
	"/group/get_incremental_join_groups":           "group.group/getIncrementalJoinGroup",
	"/group/get_incremental_group_members":         "group.group/getIncrementalGroupMember",
	"/group/get_incremental_group_members_batch":   "group.group/batchGetIncrementalGroupMember",
	"/group/get_full_group_member_user_ids":        "group.group/getFullGroupMemberUserIDs",
	"/group/get_full_join_group_ids":               "group.group/getFullJoinGroupIDs",
	"/group/get_group_application_unhandled_count": "group.group/getGroupApplicationUnhandledCount",
	"/statistics/group/create":                     "group.group/groupCreateCount",

	"/auth/get_admin_token": "auth.auth/getAdminToken",
	"/auth/get_user_token":  "auth.auth/getUserToken",
	"/auth/parse_token":     "auth.auth/parseToken",
	"/auth/force_logout":    "auth.auth/forceLogout",

	"/third/fcm_update_token":           "third.third/fcmUpdateToken",
	"/third/set_app_badge":              "third.third/setAppBadge",
	"/third/logs/upload":                "third.third/uploadLogs",
	"/third/logs/delete":                "third.third/deleteLogs",
	"/third/logs/search":                "third.third/searchLogs",
	"/object/part_limit":                "third.third/partLimit",
	"/object/part_size":                 "third.third/partSize",
	"/object/initiate_multipart_upload": "third.third/initiateMultipartUpload",
	"/object/auth_sign":                 "third.third/authSign",
	"/object/complete_multipart_upload": "third.third/completeMultipartUpload",
	"/object/access_url":                "third.third/accessURL",
	"/object/initiate_form_data":        "third.third/initiateFormData",
	"/object/complete_form_data":        "third.third/completeFormData",

	"/msg/newest_seq":                             "msg.msg/getMaxSeq",
	"/msg/search_msg":                             "msg.msg/searchMessage",
	"/msg/pull_msg_by_seq":                        "msg.msg/pullMessageBySeqs",
	"/msg/revoke_msg":                             "msg.msg/revokeMsg",
	"/msg/mark_msgs_as_read":                      "msg.msg/markMsgsAsRead",
	"/msg/mark_conversation_as_read":              "msg.msg/markConversationAsRead",
	"/msg/get_conversations_has_read_and_max_seq": "msg.msg/getConversationsHasReadAndMaxSeq",
	"/msg/set_conversation_has_read_seq":          "msg.msg/setConversationHasReadSeq",
	"/msg/clear_conversation_msg":                 "msg.msg/clearConversationsMsg",
	"/msg/user_clear_all_msg":                     "msg.msg/userClearAllMsg",
	"/msg/delete_msgs":                            "msg.msg/deleteMsgs",
	"/msg/delete_msg_phsical_by_seq":              "msg.msg/deleteMsgPhysicalBySeq",
	"/msg/delete_msg_physical":                    "msg.msg/deleteMsgPhysical",
	"/msg/check_msg_is_send_success":              "msg.msg/getSendMsgStatus",
	"/msg/get_server_time":                        "msg.msg/getServerTime",
	"/msg/get_stream_msg":                         "msg.msg/getStreamMsg",
	"/msg/append_stream_msg":                      "msg.msg/appendStreamMsg",
	"/statistics/user/active":                     "msg.msg/getActiveUser",
	"/statistics/group/active":                    "msg.msg/getActiveGroup",

	"/conversation/get_sorted_conversation_list":    "conversation.conversation/getSortedConversationList",
	"/conversation/get_all_conversations":           "conversation.conversation/getAllConversations",
	"/conversation/get_conversation":                "conversation.conversation/getConversation",
	"/conversation/get_conversations":               "conversation.conversation/getConversations",
	"/conversation/set_conversations":               "conversation.conversation/setConversations",
	"/conversation/get_full_conversation_ids":       "conversation.conversation/getFullOwnerConversationIDs",
	"/conversation/get_incremental_conversations":   "conversation.conversation/getIncrementalConversation",
	"/conversation/get_owner_conversation":          "conversation.conversation/getOwnerConversation",
	"/conversation/get_not_notify_conversation_ids": "conversation.conversation/getNotNotifyConversationIDs",
	"/conversation/get_pinned_conversation_ids":     "conversation.conversation/getPinnedConversationIDs",
	"/conversation/delete_conversations":            "conversation.conversation/deleteConversations",
	"/conversation/update_conversations_by_user":    "conversation.conversation/updateConversationsByUser",
}

// apiHandlers are the POST routes with logic of their own, tested one by one.
var apiHandlers = []string{
	"/user/get_users_online_status", "/user/get_users_online_token_detail",
	"/msg/send_msg", "/msg/send_business_notification", "/msg/batch_send_msg", "/msg/send_simple_msg",
	"/jssdk/get_conversations", "/jssdk/get_active_conversations",
	"/config/get_config_list", "/config/get_config", "/config/set_config", "/config/reset_config",
	"/config/set_enable_config_manager", "/config/get_enable_config_manager", "/restart",
}

func findAPIMethod(t *testing.T, name string) protoreflect.MethodDescriptor {
	t.Helper()
	var found protoreflect.MethodDescriptor
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		for i := range fd.Services().Len() {
			s := fd.Services().Get(i)
			for j := range s.Methods().Len() {
				if m := s.Methods().Get(j); strings.EqualFold("openim."+name, string(s.FullName())+"/"+string(m.Name())) {
					found = m
				}
			}
		}
		return true
	})
	require.NotNil(t, found, name)
	return found
}

func newAPIMessage(t *testing.T, d protoreflect.MessageDescriptor) proto.Message {
	t.Helper()
	mt, err := protoregistry.GlobalTypes.FindMessageByName(d.FullName())
	require.NoError(t, err)
	m := mt.New()
	fillAPIMessage(m, 3)
	return m.Interface()
}

func TestRouter_EveryRouteCallsItsRPCUnchanged(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	for path, rpc := range apiRoutes {
		t.Run(path[1:], func(t *testing.T) {
			md := findAPIMethod(t, rpc)
			req, answer := newAPIMessage(t, md.Input()), newAPIMessage(t, md.Output())
			reg.calls = nil
			reg.on(string(md.Name()), func(_, resp proto.Message) error { proto.Merge(resp, answer); return nil })
			defer delete(reg.handle, string(md.Name()))

			got := postAPI(t, r, "alice", path, req)
			require.Zero(t, got.ErrCode, got.raw)
			require.Len(t, reg.calls, 1)
			call := reg.calls[0]
			assert.Equal(t, "/"+string(md.Parent().FullName())+"/"+string(md.Name()), call.method)
			switch v := req.(type) { // the server decides on the prefix, not the caller
			case *third.InitiateMultipartUploadReq:
				v.UrlPrefix = "http://example.com/object/"
			case *third.CompleteMultipartUploadReq:
				v.UrlPrefix = "http://example.com/object/"
			case *third.CompleteFormDataReq:
				v.UrlPrefix = "http://example.com/object/"
			}
			assert.True(t, proto.Equal(req, call.req), "want %v\ngot  %v", req, call.req)
			if strings.HasPrefix(path, "/auth/get_admin") || strings.HasPrefix(path, "/auth/parse") {
				assert.Empty(t, call.opUserID)
			} else {
				assert.Equal(t, "alice", call.opUserID)
			}
			assert.False(t, call.admin)
			want, err := json.Marshal(apiresp.ApiSuccess(answer))
			require.NoError(t, err)
			assert.JSONEq(t, string(want), got.raw)
		})
	}
}

func TestRouter_AllRoutesAreCovered(t *testing.T) {
	r, _ := newAPIRouter(t, apiTestConfig())
	var got []string
	for _, route := range r.Routes() {
		if route.Method == http.MethodPost {
			got = append(got, route.Path)
		}
	}
	want := append([]string{}, apiHandlers...)
	for p := range apiRoutes {
		want = append(want, p)
	}
	assert.ElementsMatch(t, want, got)
}

func TestRouter_EveryPostNeedsOperationIDAndToken(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	for _, route := range r.Routes() {
		if route.Method != http.MethodPost {
			continue
		}
		body := func() *strings.Reader { return strings.NewReader("{}") }
		got := serveAPI(r, http.MethodPost, route.Path, map[string]string{"token": "admin-token"}, body())
		assert.Equal(t, 1001, got.ErrCode, "%s without operationID", route.Path)
		assert.Contains(t, got.ErrDlt, "operationID")
		if route.Path == "/auth/get_admin_token" || route.Path == "/auth/parse_token" {
			continue
		}
		got = serveAPI(r, http.MethodPost, route.Path, map[string]string{"operationID": "op"}, body())
		assert.Equal(t, 1001, got.ErrCode, "%s without token", route.Path)
		assert.Contains(t, got.ErrDlt, "token")
		got = serveAPI(r, http.MethodPost, route.Path, map[string]string{"operationID": "op", "token": "forged"}, body())
		assert.Equal(t, 1502, got.ErrCode, "%s with a bad token", route.Path)
	}
	assert.Empty(t, reg.calls)
}

func TestRouter_BadRequests(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	for name, body := range map[string]string{
		"not json": "x", "empty body": "", "wrong type": `{"userID":1}`, "array": `[]`,
		"rejected by Check": `{"userID":""}`,
	} {
		got := postAPI(t, r, "alice", "/friend/get_friend_id", body)
		assert.Equal(t, http.StatusOK, got.status, name)
		assert.Equal(t, 1001, got.ErrCode, name)
	}
	assert.Empty(t, reg.calls)
	assert.Equal(t, http.StatusNotFound, postAPI(t, r, "alice", "/no/such/route", "{}").status)
}

func TestRouter_RPCErrorAndPanic(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("getFriendIDs", func(_, _ proto.Message) error { return errAPIDownstream })
	got := postAPI(t, r, "alice", "/friend/get_friend_id", `{"userID":"alice"}`)
	assert.Equal(t, 500, got.ErrCode)
	reg.on("getFriendIDs", func(_, _ proto.Message) error { panic("boom") })
	got = postAPI(t, r, "alice", "/friend/get_friend_id", `{"userID":"alice"}`)
	assert.Equal(t, http.StatusInternalServerError, got.status)
	assert.NotContains(t, got.raw, "boom")
}

func TestRouter_CORS(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	got := serveAPI(r, http.MethodOptions, "/msg/send_msg", nil, nil)
	assert.Equal(t, http.StatusOK, got.status, "a preflight carries neither token nor operationID")
	assert.Equal(t, "*", got.header.Get("Access-Control-Allow-Origin"))
	assert.Equal(t, "false", got.header.Get("Access-Control-Allow-Credentials"))
	assert.Empty(t, reg.calls)
}

func TestRouter_Compression(t *testing.T) {
	for level, zipped := range map[int]bool{NoCompression: false, DefaultCompression: true, BestCompression: true, BestSpeed: true} {
		cfg := apiTestConfig()
		cfg.API.Api.CompressionLevel = level
		r, _ := newAPIRouter(t, cfg)
		got := serveAPI(r, http.MethodPost, "/friend/get_friend_id", map[string]string{"Accept-Encoding": "gzip"}, nil)
		assert.Equal(t, zipped, got.header.Get("Content-Encoding") == "gzip", "level %d", level)
	}
}

func TestRouter_NeedsEveryService(t *testing.T) {
	for _, s := range []string{"auth", "user", "group", "friend", "conversation", "third", "msg"} {
		_, err := newGinRouter(context.Background(), &apiRegistry{missing: s}, apiTestConfig())
		assert.ErrorIs(t, err, errAPIDownstream, s)
	}
	assert.Error(t, Start(context.Background(), apiTestConfig(), &apiRegistry{}, nil), "no port configured")
}
