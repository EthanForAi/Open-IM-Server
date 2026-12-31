package api

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/user"
)

type apiJSON = map[string]any

func apiTextMsg(change apiJSON) apiJSON {
	m := apiJSON{"sendID": "alice", "recvID": "bob", "sessionType": constant.SingleChatType,
		"contentType": constant.Text, "content": apiJSON{"content": "hi"}}
	for k, v := range change {
		if v == nil {
			delete(m, k)
		} else {
			m[k] = v
		}
	}
	return m
}

func sentMsg(t *testing.T, reg *apiRegistry) *sdkws.MsgData {
	t.Helper()
	for _, c := range reg.calls {
		if r, ok := c.req.(*msg.SendMsgReq); ok {
			return r.MsgData
		}
	}
	t.Fatalf("no message was sent, calls: %v", reg.methods())
	return nil
}

func answerSend(_, resp proto.Message) error {
	r := resp.(*msg.SendMsgResp)
	r.ServerMsgID, r.ClientMsgID, r.SendTime = "s1", "c1", 99
	return nil
}

func TestSendMessage_BuildsTheMessage(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("SendMsg", answerSend)
	got := postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(apiJSON{
		"senderNickname": "Alice", "senderFaceURL": "face", "senderPlatformID": 1, "sendTime": 77, "ex": "ex",
		"offlinePushInfo": apiJSON{"title": "T"}}))
	require.Zero(t, got.ErrCode, got.raw)
	assert.JSONEq(t, `{"serverMsgID":"s1","clientMsgID":"c1","sendTime":99}`, string(got.Data))

	m := sentMsg(t, reg)
	assert.NotEmpty(t, m.ClientMsgID)
	assert.NotZero(t, m.CreateTime)
	assert.JSONEq(t, `{"content":"hi"}`, string(m.Content))
	m.ClientMsgID, m.CreateTime, m.Content = "", 0, nil
	assert.True(t, proto.Equal(&sdkws.MsgData{SendID: "alice", RecvID: "bob", SenderNickname: "Alice", SenderFaceURL: "face",
		SenderPlatformID: 1, SessionType: constant.SingleChatType, MsgFrom: constant.SysMsgType, ContentType: constant.Text,
		SendTime: 77, OfflinePushInfo: &sdkws.OfflinePushInfo{Title: "T"}, Ex: "ex"}, m), "%v", m)
	assert.Equal(t, []string{"SendMsg", "SetSendMsgStatus"}, reg.methods())
	assert.EqualValues(t, constant.MsgSendSuccessed, reg.calls[1].req.(*msg.SetSendMsgStatusReq).Status)
}

func apiPicture() apiJSON {
	p := apiJSON{"type": "png", "width": 1, "height": 1, "url": "u"}
	return apiJSON{"sourcePicture": p, "bigPicture": p, "snapshotPicture": p}
}

func without(m apiJSON, key string) apiJSON {
	m = maps.Clone(m)
	delete(m, key)
	return m
}

func TestSendMessage_ContentTypes(t *testing.T) {
	video := apiJSON{"videoUrl": "u", "videoType": "mp4", "videoSize": 1, "duration": 1, "snapshotUrl": "s", "snapshotWidth": 1, "snapshotHeight": 1}
	for _, tc := range []struct {
		name        string
		contentType int
		content     apiJSON
		required    string // leaving this field out is an error
	}{
		{"text", constant.Text, apiJSON{"content": "hi"}, "content"},
		{"picture", constant.Picture, apiPicture(), "bigPicture"},
		{"voice", constant.Voice, apiJSON{"sourceUrl": "u", "duration": 1}, "duration"},
		{"video", constant.Video, video, "snapshotUrl"},
		{"file", constant.File, apiJSON{"sourceUrl": "u", "fileName": "f", "fileSize": 1}, "fileSize"},
		{"at", constant.AtText, apiJSON{"text": "@bob", "atUserList": []string{"bob"}}, "atUserList"},
		{"custom", constant.Custom, apiJSON{"data": "d"}, "data"},
		{"markdown", constant.MarkdownText, apiJSON{"content": "# hi"}, "content"},
		{"stream", constant.Stream, apiJSON{"type": "t", "content": "c"}, ""},
		{"quote", constant.Quote, apiJSON{"text": "q"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, reg := newAPIRouter(t, apiTestConfig())
			got := postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(apiJSON{"contentType": tc.contentType, "content": tc.content}))
			require.Zero(t, got.ErrCode, got.raw)
			want, _ := json.Marshal(tc.content)
			m := sentMsg(t, reg)
			assert.JSONEq(t, string(want), string(m.Content))
			if tc.name == "at" {
				assert.Equal(t, []string{"bob"}, m.AtUserIDList)
			}
			if tc.required == "" {
				return
			}
			reg.calls = nil
			got = postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(apiJSON{"contentType": tc.contentType, "content": without(tc.content, tc.required)}))
			assert.NotZero(t, got.ErrCode)
			assert.Empty(t, reg.calls, "nothing is sent")
		})
	}
	for _, contentType := range []int{-1, 100, constant.Location, constant.Merger, constant.Revoke, constant.BusinessNotification, constant.NotificationBegin} {
		r, reg := newAPIRouter(t, apiTestConfig())
		got := postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(apiJSON{"contentType": contentType}))
		assert.Equal(t, 1001, got.ErrCode, contentType)
		assert.Empty(t, reg.calls)
	}
}

// KNOWN ISSUE, current behavior. Missing or wrongly typed content fields are the caller's mistake, but the
// validation error has no code and is reported as 500 ServerInternalError. It should be 1001 ArgsError.
func TestKnownIssue_InvalidMessageContentIsReportedAsServerError(t *testing.T) {
	r, _ := newAPIRouter(t, apiTestConfig())
	for name, change := range map[string]apiJSON{
		"required field missing": {"contentType": constant.Custom, "content": apiJSON{"description": "x"}},
		"wrong type":             {"contentType": constant.Voice, "content": apiJSON{"sourceUrl": "u", "duration": "long"}},
	} {
		assert.Equal(t, 500, postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(change)).ErrCode, name)
	}
}

func TestSendMessage_AtListLimit(t *testing.T) {
	r, _ := newAPIRouter(t, apiTestConfig())
	for n, ok := range map[int]bool{1000: true, 1001: false} {
		got := postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(apiJSON{"contentType": constant.AtText,
			"content": apiJSON{"text": "x", "atUserList": strings.Split(strings.Repeat("u,", n-1)+"u", ",")}}))
		assert.Equal(t, ok, got.ErrCode == 0, n)
	}
}

func TestSendMessage_ArgumentsBySession(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change apiJSON
		ok     bool
	}{
		{"single without receiver", apiJSON{"recvID": nil}, false},
		{"notification without receiver", apiJSON{"recvID": nil, "sessionType": constant.NotificationChatType}, false},
		{"group", apiJSON{"recvID": nil, "groupID": "g1", "sessionType": constant.ReadGroupChatType}, true},
		{"group without group", apiJSON{"sessionType": constant.ReadGroupChatType}, false},
		{"write group without group", apiJSON{"sessionType": constant.WriteGroupChatType}, false},
		{"no sender", apiJSON{"sendID": nil}, false},
		{"no content", apiJSON{"content": nil}, false},
		{"no content type", apiJSON{"contentType": nil}, false},
		{"no session type", apiJSON{"sessionType": nil}, false},
		{"content is a string", apiJSON{"content": "hi"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, reg := newAPIRouter(t, apiTestConfig())
			got := postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(tc.change))
			if tc.ok {
				assert.Zero(t, got.ErrCode, got.raw)
				assert.Equal(t, "g1", sentMsg(t, reg).GroupID)
				return
			}
			assert.Equal(t, 1001, got.ErrCode)
			assert.Empty(t, reg.calls)
		})
	}
}

func TestSendMessage_OnlineOnlyAndNoOfflinePush(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	off := map[string]bool{constant.IsHistory: false, constant.IsPersistent: false, constant.IsSenderSync: false, constant.IsConversationUpdate: false}
	postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(apiJSON{"isOnlineOnly": true}))
	assert.Equal(t, off, sentMsg(t, reg).Options)
	reg.calls = nil
	postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(apiJSON{"notOfflinePush": true}))
	assert.Equal(t, map[string]bool{constant.IsOfflinePush: false}, sentMsg(t, reg).Options)
	reg.calls = nil
	postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(nil))
	assert.Empty(t, sentMsg(t, reg).Options)
}

func TestSendMessage_OANotification(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	content := apiJSON{"notificationName": "news", "notificationType": 1, "text": "hello", "mixType": 5}
	body := apiTextMsg(apiJSON{"sendID": "newsbot", "contentType": constant.OANotification, "content": content})
	require.Zero(t, postAPI(t, r, "admin", "/msg/send_msg", body).ErrCode)
	assert.Equal(t, "newsbot", reg.calls[0].req.(*user.GetNotificationAccountReq).UserID)
	m := sentMsg(t, reg)
	assert.EqualValues(t, constant.NotificationChatType, m.SessionType, "whatever the caller said")
	var elem sdkws.NotificationElem
	require.NoError(t, json.Unmarshal(m.Content, &elem))
	want, _ := json.Marshal(content)
	assert.JSONEq(t, string(want), elem.Detail)

	content["mixType"] = 6
	assert.NotZero(t, postAPI(t, r, "admin", "/msg/send_msg", body).ErrCode)

	content["mixType"] = 0
	reg.calls = nil
	reg.on("getNotificationAccount", func(_, _ proto.Message) error { return servererrs.ErrUserIDNotFound.Wrap() })
	assert.Equal(t, servererrs.UserIDNotFoundError, postAPI(t, r, "admin", "/msg/send_msg", body).ErrCode)
	assert.Len(t, reg.calls, 1, "the sender must be a notification account")
}

func TestSendEndpoints_AdminOnly(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	batch := apiTextMsg(apiJSON{"recvIDs": []string{"bob"}})
	notice := apiJSON{"sendUserID": "alice", "recvUserID": "bob"}
	for path, body := range map[string]apiJSON{"/msg/send_msg": apiTextMsg(nil), "/msg/batch_send_msg": batch, "/msg/send_business_notification": notice} {
		assert.Equal(t, 1002, postAPI(t, r, "alice", path, body).ErrCode, "%s, even in one's own name", path)
	}
	assert.Empty(t, reg.calls)
}

func TestSendMessage_ReportsWebhookChanges(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("SendMsg", func(req, resp proto.Message) error {
		mod := proto.Clone(req.(*msg.SendMsgReq).MsgData).(*sdkws.MsgData)
		mod.Content, mod.Ex, mod.ServerMsgID = []byte(`{"content":"***"}`), "checked", "new"
		resp.(*msg.SendMsgResp).Modify = mod
		return nil
	})
	got := postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(nil))
	var data struct{ Modify map[string]any }
	require.NoError(t, json.Unmarshal(got.Data, &data))
	assert.Equal(t, map[string]any{"content": `{"content":"***"}`, "ex": "checked"}, data.Modify)
	assert.Equal(t, 1, strings.Count(got.raw, `"modify"`))
}

func TestSendMessage_RPCFailure(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("SendMsg", func(_, _ proto.Message) error { return servererrs.ErrMessageHasReadDisable.Wrap() })
	assert.Equal(t, servererrs.MessageHasReadDisable, postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(nil)).ErrCode)
	assert.Equal(t, []string{"SendMsg"}, reg.methods(), "not marked as sent")
}

// KNOWN ISSUE, current behavior. The message is already accepted when the status record is written. If only that
// record fails, the caller gets an error without the message IDs, retries, and the receiver sees the message
// twice (every call makes a new clientMsgID). The error should be logged and the IDs returned.
func TestKnownIssue_SentMessageIsReportedAsFailedWhenTheStatusRecordFails(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("SetSendMsgStatus", func(_, _ proto.Message) error { return errAPIDownstream })
	reg.on("SendMsg", answerSend)
	got := postAPI(t, r, "admin", "/msg/send_msg", apiTextMsg(nil))
	assert.Equal(t, 500, got.ErrCode)
	assert.Empty(t, got.Data)
	sentMsg(t, reg)
}

func TestBusinessNotification_Targets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  apiJSON
		session int32 // 0 means rejected
	}{
		{"to a user", apiJSON{"recvUserID": "bob"}, constant.SingleChatType},
		{"to a group", apiJSON{"recvGroupID": "g1"}, constant.ReadGroupChatType},
		{"to nobody", apiJSON{}, 0},
		{"to both", apiJSON{"recvUserID": "bob", "recvGroupID": "g1"}, 0},
		{"without sender", apiJSON{"recvUserID": "bob", "sendUserID": ""}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, reg := newAPIRouter(t, apiTestConfig())
			reg.on("SendMsg", answerSend)
			body := apiJSON{"sendUserID": "alice", "key": "k", "data": "d"}
			maps.Copy(body, tc.change)
			got := postAPI(t, r, "admin", "/msg/send_business_notification", body)
			if tc.session == 0 {
				assert.Equal(t, 1001, got.ErrCode)
				assert.Empty(t, reg.calls)
				return
			}
			require.Zero(t, got.ErrCode, got.raw)
			m := sentMsg(t, reg)
			assert.Equal(t, tc.session, m.SessionType)
			assert.EqualValues(t, constant.BusinessNotification, m.ContentType)
			assert.EqualValues(t, constant.SysMsgType, m.MsgFrom)
			assert.Equal(t, []string{"alice", fmt.Sprint(body["recvUserID"]), fmt.Sprint(body["recvGroupID"])},
				[]string{m.SendID, orNil(m.RecvID), orNil(m.GroupID)})
			var elem sdkws.NotificationElem
			require.NoError(t, json.Unmarshal(m.Content, &elem))
			assert.JSONEq(t, `{"key":"k","data":"d"}`, elem.Detail)
			assert.False(t, m.Options[constant.IsHistory], "reliabilityLevel 1 is the default: not stored")
		})
	}
}

func orNil(s string) string {
	if s == "" {
		return "<nil>"
	}
	return s
}

func TestBusinessNotification_Options(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	postAPI(t, r, "admin", "/msg/send_business_notification",
		apiJSON{"sendUserID": "alice", "recvUserID": "bob", "sendMsg": true, "reliabilityLevel": 2})
	o := sentMsg(t, reg).Options
	assert.True(t, o[constant.IsHistory] && o[constant.IsPersistent])
	assert.True(t, o[constant.IsSendMsg], "sendMsg shows it as a chat message")

	reg.on("SendMsg", func(_, _ proto.Message) error { return errAPIDownstream })
	assert.Equal(t, 500, postAPI(t, r, "admin", "/msg/send_business_notification", apiJSON{"sendUserID": "a", "recvUserID": "b"}).ErrCode)
}

func TestBatchSend_ReportsEachReceiver(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("SendMsg", func(req, resp proto.Message) error {
		if req.(*msg.SendMsgReq).MsgData.RecvID == "blocked" {
			return servererrs.ErrBlockedByPeer.Wrap()
		}
		return answerSend(req, resp)
	})
	got := postAPI(t, r, "admin", "/msg/batch_send_msg", apiTextMsg(apiJSON{"recvIDs": []string{"bob", "blocked", "carol"}}))
	assert.JSONEq(t, `{"results":[
		{"serverMsgID":"s1","clientMsgID":"c1","sendTime":99,"recvID":"bob"},
		{"serverMsgID":"s1","clientMsgID":"c1","sendTime":99,"recvID":"carol"}],"failedUserIDs":["blocked"]}`, string(got.Data))
	assert.Len(t, reg.calls, 3)

	reg.calls = nil
	assert.Zero(t, postAPI(t, r, "admin", "/msg/batch_send_msg", apiTextMsg(apiJSON{"recvIDs": []string{}})).ErrCode)
	assert.Empty(t, reg.calls)
	assert.Equal(t, 1001, postAPI(t, r, "admin", "/msg/batch_send_msg", apiTextMsg(nil)).ErrCode, "recvIDs is required")
	assert.Equal(t, 1001, postAPI(t, r, "admin", "/msg/batch_send_msg", apiTextMsg(apiJSON{"recvIDs": []string{"b"}, "contentType": 100})).ErrCode)
}

func TestBatchSend_ToAllUsersReadsEveryPage(t *testing.T) {
	for _, total := range []int{0, 499, 500, 501} {
		r, reg := newAPIRouter(t, apiTestConfig())
		reg.on("getAllUserID", func(req, resp proto.Message) error {
			p := req.(*user.GetAllUserIDReq).Pagination
			for i := (p.PageNumber - 1) * p.ShowNumber; i < min(p.PageNumber*p.ShowNumber, int32(total)); i++ {
				resp.(*user.GetAllUserIDResp).UserIDs = append(resp.(*user.GetAllUserIDResp).UserIDs, fmt.Sprint("u", i))
			}
			return nil
		})
		got := postAPI(t, r, "admin", "/msg/batch_send_msg", apiTextMsg(apiJSON{"isSendAll": true, "recvIDs": []string{"ignored"}}))
		require.Zero(t, got.ErrCode)
		seen := map[string]bool{}
		for _, c := range reg.calls {
			if m, ok := c.req.(*msg.SendMsgReq); ok {
				seen[m.MsgData.RecvID] = true
			}
		}
		assert.Len(t, seen, total)
		assert.False(t, seen["ignored"])

		reg.calls = nil
		reg.on("getAllUserID", func(_, _ proto.Message) error { return errAPIDownstream })
		got = postAPI(t, r, "admin", "/msg/batch_send_msg", apiTextMsg(apiJSON{"isSendAll": true, "recvIDs": []string{}}))
		assert.Equal(t, 500, got.ErrCode)
		assert.Len(t, reg.calls, 1, "nothing is sent to a part of the users")
	}
}

func simplePath(key any) string {
	b, _ := json.Marshal(key)
	return "/msg/send_simple_msg?key=" + url.QueryEscape(base64.StdEncoding.EncodeToString(b))
}

func TestSendSimpleMessage_AnswersTheConversationOfTheKey(t *testing.T) {
	for name, tc := range map[string]struct {
		key  apiJSON
		want *sdkws.MsgData
	}{
		// The key describes the original message, so sender and receiver change places.
		"single": {apiJSON{"sendID": "bob", "recvID": "bot"}, &sdkws.MsgData{SendID: "bot", RecvID: "bob", SessionType: constant.SingleChatType}},
		"group":  {apiJSON{"sendID": "bob", "groupID": "g1"}, &sdkws.MsgData{SendID: "helper", GroupID: "g1", SessionType: constant.ReadGroupChatType}},
	} {
		t.Run(name, func(t *testing.T) {
			r, reg := newAPIRouter(t, apiTestConfig())
			reg.on("SendSimpleMsg", func(_, resp proto.Message) error {
				resp.(*msg.SendSimpleMsgResp).ServerMsgID = "s1"
				return nil
			})
			got := postAPI(t, r, "bot", simplePath(tc.key), apiJSON{"sendID": "helper", "content": "**hi**", "ex": "e"})
			require.Zero(t, got.ErrCode, got.raw)
			assert.Contains(t, string(got.Data), `"serverMsgID":"s1"`)
			assert.Equal(t, []string{"SendSimpleMsg", "SetSendMsgStatus"}, reg.methods())
			assert.Equal(t, "bot", reg.calls[0].opUserID, "the message service checks who may send")
			m := reg.calls[0].req.(*msg.SendSimpleMsgReq).MsgData
			assert.Contains(t, string(m.Content), "**hi**")
			assert.NotEmpty(t, m.ClientMsgID)
			tc.want.ContentType, tc.want.MsgFrom, tc.want.SenderPlatformID, tc.want.Ex = constant.MarkdownText, constant.UserMsgType, constant.AdminPlatformID, "e"
			tc.want.Content, tc.want.ClientMsgID = m.Content, m.ClientMsgID
			assert.True(t, proto.Equal(tc.want, m), "%v", m)
		})
	}
}

// KNOWN ISSUE, current behavior. MarkdownTextElem has no json tag, so this endpoint stores {"Content": ...} while
// every other sender of a markdown message stores {"content": ...}. The Go SDK ignores the case, but callbacks and
// clients that parse the JSON themselves find no text. The key must be "content".
func TestKnownIssue_SimpleMessageContentKeyIsCapitalized(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	postAPI(t, r, "bot", simplePath(apiJSON{"sendID": "bob", "recvID": "bot"}), apiJSON{"content": "hi"})
	assert.JSONEq(t, `{"Content":"hi"}`, string(reg.calls[0].req.(*msg.SendSimpleMsgReq).MsgData.Content))
}

func TestSendSimpleMessage_Rejections(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	ok := simplePath(apiJSON{"sendID": "bob", "recvID": "bot"})
	for name, tc := range map[string]struct {
		path string
		body any
	}{
		"no key":                 {"/msg/send_simple_msg", apiJSON{"content": "x"}},
		"key is not base64":      {"/msg/send_simple_msg?key=%21", apiJSON{"content": "x"}},
		"key is not json":        {"/msg/send_simple_msg?key=" + base64.URLEncoding.EncodeToString([]byte("abc")), apiJSON{"content": "x"}},
		"no content":             {ok, apiJSON{}},
		"no original sender":     {simplePath(apiJSON{"recvID": "bot"}), apiJSON{"content": "x"}},
		"no original receiver":   {simplePath(apiJSON{"sendID": "bob"}), apiJSON{"content": "x"}},
		"group without a sender": {simplePath(apiJSON{"sendID": "bob", "groupID": "g"}), apiJSON{"content": "x"}},
	} {
		assert.Equal(t, 1001, postAPI(t, r, "bot", tc.path, tc.body).ErrCode, name)
	}
	assert.Empty(t, reg.calls)

	reg.on("SetSendMsgStatus", func(_, _ proto.Message) error { return errAPIDownstream })
	assert.Equal(t, 500, postAPI(t, r, "bot", ok, apiJSON{"content": "x"}).ErrCode)
	reg.on("SendSimpleMsg", func(_, _ proto.Message) error { return servererrs.ErrNoPermission.Wrap() })
	assert.Equal(t, 1002, postAPI(t, r, "bot", ok, apiJSON{"content": "x"}).ErrCode)
}

func TestGetModifyFields_NothingToCompare(t *testing.T) {
	m := &MessageApi{}
	assert.Nil(t, m.getModifyFields(nil, &sdkws.MsgData{}))
	assert.Nil(t, m.getModifyFields(&sdkws.MsgData{}, nil))
	assert.Nil(t, m.getModifyFields(&sdkws.MsgData{Ex: "a"}, &sdkws.MsgData{Ex: "a"}))
}
