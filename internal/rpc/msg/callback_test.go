package msg

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	cbapi "github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/protocol/constant"
	pbmsg "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

const refuseReply = `{"actionCode":0,"nextCode":1,"errCode":5001,"errMsg":"blocked word","errDlt":"detail"}`

// sendCase describes the two chat types, which have the same webhooks with different names.
type sendCase struct {
	name, before, after string
	req                 func() *pbmsg.SendMsgReq
	setBefore           func(c *config.Webhooks, v config.BeforeConfig)
	setAfter            func(c *config.Webhooks, v config.AfterConfig)
}

var sendCases = []sendCase{
	{"single", cbapi.CallbackBeforeSendSingleMsgCommand, cbapi.CallbackAfterSendSingleMsgCommand,
		func() *pbmsg.SendMsgReq { return singleReq("alice", "bob") },
		func(c *config.Webhooks, v config.BeforeConfig) { c.BeforeSendSingleMsg = v },
		func(c *config.Webhooks, v config.AfterConfig) { c.AfterSendSingleMsg = v }},
	{"group", cbapi.CallbackBeforeSendGroupMsgCommand, cbapi.CallbackAfterSendGroupMsgCommand,
		func() *pbmsg.SendMsgReq { return groupReq("alice") },
		func(c *config.Webhooks, v config.BeforeConfig) { c.BeforeSendGroupMsg = v },
		func(c *config.Webhooks, v config.AfterConfig) { c.AfterSendGroupMsg = v }},
}

func TestWebhookBeforeSend(t *testing.T) {
	for _, sc := range sendCases {
		for _, tt := range []struct {
			name        string
			conf        config.BeforeConfig
			contentType int32
			reply       string
			called      bool
			want        errs.CodeError
		}{
			{"disabled", config.BeforeConfig{}, constant.Text, refuseReply, false, nil},
			{"allowed", config.BeforeConfig{Enable: true, Timeout: 5}, constant.Text, "{}", true, nil},
			{"refused", config.BeforeConfig{Enable: true, Timeout: 5}, constant.Text, refuseReply, true, errs.NewCodeError(5001, "blocked word")},
			{"error code without stop is ignored", config.BeforeConfig{Enable: true, Timeout: 5}, constant.Text, `{"errCode":5001,"nextCode":0}`, true, nil},
			{"reply is not JSON", config.BeforeConfig{Enable: true, Timeout: 5}, constant.Text, "oops", true, servererrs.ErrData},
			{"denied type", config.BeforeConfig{Enable: true, Timeout: 5, DeniedTypes: []int32{constant.Text}}, constant.Text, refuseReply, false, nil},
			{"other type is denied", config.BeforeConfig{Enable: true, Timeout: 5, DeniedTypes: []int32{constant.Picture}}, constant.Text, "{}", true, nil},
			{"typing", config.BeforeConfig{Enable: true, Timeout: 5}, constant.Typing, refuseReply, false, nil},
			{"notification", config.BeforeConfig{Enable: true, Timeout: 5}, constant.GroupInfoSetNotification, refuseReply, false, nil},
		} {
			t.Run(sc.name+"/"+tt.name, func(t *testing.T) {
				h := newMT(t)
				hook := h.startHook(map[string]string{sc.before: tt.reply})
				sc.setBefore(&h.s.config.WebhooksConfig, tt.conf)
				req := sc.req()
				req.MsgData.ContentType = tt.contentType
				_, err := h.s.SendMsg(h.ctx("alice"), req)
				calls := h.called(hook, sc.before)
				if tt.called {
					require.Len(t, calls, 1)
				} else {
					require.Empty(t, calls)
				}
				if tt.want != nil {
					require.True(t, tt.want.Is(err), "%v", err)
					require.Empty(t, h.store.queuedMsgs())
					return
				}
				require.NoError(t, err)
				require.Len(t, h.store.queuedMsgs(), 1)
			})
		}
	}
}

func TestWebhookBeforeSend_RequestBody(t *testing.T) {
	for _, sc := range sendCases {
		t.Run(sc.name, func(t *testing.T) {
			h := newMT(t)
			hook := h.startHook(nil)
			sc.setBefore(&h.s.config.WebhooksConfig, config.BeforeConfig{Enable: true, Timeout: 5})
			req := sc.req()
			req.MsgData.SenderPlatformID = 2
			req.MsgData.SenderNickname = "Alice"
			req.MsgData.SenderFaceURL = "a.png"
			req.MsgData.Ex = "extra"
			req.MsgData.AtUserIDList = []string{"bob"}
			_, err := h.s.SendMsg(h.ctx("alice"), req)
			require.NoError(t, err)
			calls := h.called(hook, sc.before)
			require.Len(t, calls, 1)
			body := calls[0].body
			require.Equal(t, "op-1", calls[0].header.Get(constant.OperationID))
			for k, want := range map[string]any{
				"callbackCommand": sc.before, "operationID": "op-1", "sendID": "alice", "clientMsgID": "client-1", "content": `{"content":"hi"}`,
				"contentType": float64(constant.Text), "sessionType": float64(req.MsgData.SessionType), "senderPlatformID": float64(2),
				"senderNickname": "Alice", "faceURL": "a.png", "ex": "extra", "atUserList": []any{"bob"},
				"serverMsgID": req.MsgData.ServerMsgID, "sendTime": float64(req.MsgData.SendTime),
			} {
				require.Equal(t, want, body[k], k)
			}
			if sc.name == "single" {
				require.Equal(t, "bob", body["recvID"])
			} else {
				require.Equal(t, "g1", body["groupID"])
			}
		})
	}
}

func TestWebhookBeforeSend_ServerUnreachable(t *testing.T) {
	for _, sc := range sendCases {
		t.Run(sc.name, func(t *testing.T) {
			h := newMT(t) // the default webhook URL has no listener
			sc.setBefore(&h.s.config.WebhooksConfig, config.BeforeConfig{Enable: true, Timeout: 1})
			_, err := h.s.SendMsg(h.ctx("alice"), sc.req())
			require.True(t, servererrs.ErrNetwork.Is(err), "%v", err)
			require.Empty(t, h.store.queuedMsgs())
		})
	}
}

// KNOWN ISSUE, current behavior. No code reads failedContinue, although config/webhooks.yml sets it to true for these
// hooks. When the business server is down every message is refused. With failedContinue it should be sent.
func TestKnownIssue_FailedContinueIsIgnored(t *testing.T) {
	for _, sc := range sendCases {
		t.Run(sc.name, func(t *testing.T) {
			h := newMT(t)
			sc.setBefore(&h.s.config.WebhooksConfig, config.BeforeConfig{Enable: true, Timeout: 1, FailedContinue: true})
			_, err := h.s.SendMsg(h.ctx("alice"), sc.req())
			require.True(t, servererrs.ErrNetwork.Is(err), "%v", err)
			require.Empty(t, h.store.queuedMsgs())
		})
	}
}

func TestWebhookAfterSend(t *testing.T) {
	for _, sc := range sendCases {
		for _, tt := range []struct {
			name        string
			conf        config.AfterConfig
			contentType int32
			called      bool
		}{
			{"disabled", config.AfterConfig{}, constant.Text, false},
			{"enabled", config.AfterConfig{Enable: true, Timeout: 5}, constant.Text, true},
			{"typing", config.AfterConfig{Enable: true, Timeout: 5}, constant.Typing, false},
			{"notification", config.AfterConfig{Enable: true, Timeout: 5}, constant.GroupInfoSetNotification, false},
			{"denied type", config.AfterConfig{Enable: true, Timeout: 5, DeniedTypes: []int32{constant.Text}}, constant.Text, false},
		} {
			t.Run(sc.name+"/"+tt.name, func(t *testing.T) {
				h := newMT(t)
				hook := h.startHook(map[string]string{sc.after: refuseReply}) // the reply can not undo the message
				sc.setAfter(&h.s.config.WebhooksConfig, tt.conf)
				req := sc.req()
				req.MsgData.ContentType = tt.contentType
				_, err := h.s.SendMsg(h.ctx("alice"), req)
				require.NoError(t, err)
				require.Len(t, h.store.queuedMsgs(), 1)
				calls := h.called(hook, sc.after)
				if !tt.called {
					require.Empty(t, calls)
					return
				}
				require.Len(t, calls, 1)
				require.Equal(t, "alice", calls[0].body["sendID"])
				require.Equal(t, sc.after, calls[0].body["callbackCommand"])
				key, err := base64.StdEncoding.DecodeString(calls[0].query.Get(webhook.Key))
				require.NoError(t, err)
				var ids map[string]string
				require.NoError(t, json.Unmarshal(key, &ids))
				require.Equal(t, map[string]string{"sendID": "alice", "recvID": req.MsgData.RecvID, "groupID": req.MsgData.GroupID}, ids)
			})
		}
	}
}

func TestWebhookAfterSend_NotCalledWhenQueueFails(t *testing.T) {
	for _, sc := range sendCases {
		t.Run(sc.name, func(t *testing.T) {
			h := newMT(t)
			hook := h.startHook(nil)
			sc.setAfter(&h.s.config.WebhooksConfig, config.AfterConfig{Enable: true, Timeout: 5})
			h.failWith("SendMessage")
			_, err := h.s.SendMsg(h.ctx("alice"), sc.req())
			require.Error(t, err)
			require.Empty(t, h.called(hook, sc.after))
		})
	}
}

func TestWebhookAfterSendSingle_AttentionIDs(t *testing.T) {
	for _, tt := range []struct {
		name   string
		ids    []string
		called int
	}{{"receiver is watched", []string{"carol", "bob"}, 1}, {"receiver is not watched", []string{"alice"}, 0}} {
		t.Run(tt.name, func(t *testing.T) {
			h := newMT(t)
			hook := h.startHook(nil)
			h.s.config.WebhooksConfig.AfterSendSingleMsg = config.AfterConfig{Enable: true, Timeout: 5, AttentionIds: tt.ids}
			_, err := h.s.SendMsg(h.ctx("alice"), singleReq("alice", "bob"))
			require.NoError(t, err)
			require.Len(t, h.called(hook, cbapi.CallbackAfterSendSingleMsgCommand), tt.called)
		})
	}
}

// KNOWN ISSUE, current behavior. config/webhooks.yml says attentionIds of afterSendGroupMsg are group IDs, but the
// filter compares them with RecvID, which is empty for group messages. So the callback is never sent for watched groups.
func TestKnownIssue_AttentionIDsNeverMatchGroups(t *testing.T) {
	h := newMT(t)
	hook := h.startHook(nil)
	h.s.config.WebhooksConfig.AfterSendGroupMsg = config.AfterConfig{Enable: true, Timeout: 5, AttentionIds: []string{"g1"}}
	_, err := h.s.SendMsg(h.ctx("alice"), groupReq("alice"))
	require.NoError(t, err)
	require.Empty(t, h.called(hook, cbapi.CallbackAfterSendGroupMsgCommand))
}

func TestWebhookBeforeMsgModify_ReplacesFields(t *testing.T) {
	reply := `{"content":"{\"content\":\"***\"}","recvID":"carol","groupID":"g9","clientMsgID":"c9","serverMsgID":"s9","senderPlatformID":9,
		"senderNickname":"N9","senderFaceURL":"f9","sessionType":3,"msgFrom":200,"contentType":110,"status":2,"options":{"history":false},
		"offlinePushInfo":{"title":"T9"},"atUserIDList":["u9"],"attachedInfo":"a9","ex":"e9"}`
	for _, sc := range sendCases {
		t.Run(sc.name, func(t *testing.T) {
			h := newMT(t)
			hook := h.startHook(map[string]string{cbapi.CallbackBeforeMsgModifyCommand: reply})
			h.s.config.WebhooksConfig.BeforeMsgModify = config.BeforeConfig{Enable: true, Timeout: 5}
			req := sc.req()
			req.MsgData.OfflinePushInfo = &sdkws.OfflinePushInfo{Title: "old"}
			resp, err := h.s.SendMsg(h.ctx("alice"), req)
			require.NoError(t, err)
			require.Len(t, h.called(hook, cbapi.CallbackBeforeMsgModifyCommand), 1)
			queued := h.store.queuedMsgs()
			require.Len(t, queued, 1)
			got := queued[0].msg
			want := &sdkws.MsgData{SendID: "alice", RecvID: "carol", GroupID: "g9", ClientMsgID: "c9", ServerMsgID: "s9", SenderPlatformID: 9,
				SenderNickname: "N9", SenderFaceURL: "f9", SessionType: 3, MsgFrom: 200, ContentType: 110, Content: []byte(`{"content":"***"}`),
				Status: 2, Options: map[string]bool{"history": false}, OfflinePushInfo: &sdkws.OfflinePushInfo{Title: "T9"},
				AtUserIDList: []string{"u9"}, AttachedInfo: "a9", Ex: "e9", SendTime: got.SendTime}
			require.True(t, proto.Equal(want, got), "got %v", got)
			require.True(t, proto.Equal(want, resp.Modify), "the sender learns what was changed: %v", resp.Modify)
		})
	}
}

func TestWebhookBeforeMsgModify_NothingChanged(t *testing.T) {
	h := newMT(t)
	hook := h.startHook(nil)
	h.s.config.WebhooksConfig.BeforeMsgModify = config.BeforeConfig{Enable: true, Timeout: 5}
	resp, err := h.s.SendMsg(h.ctx("alice"), singleReq("alice", "bob"))
	require.NoError(t, err)
	require.Nil(t, resp.Modify)
	require.Len(t, h.called(hook, cbapi.CallbackBeforeMsgModifyCommand), 1)
}

func TestWebhookBeforeMsgModify_Refused(t *testing.T) {
	for _, sc := range sendCases {
		for _, tt := range []struct {
			name, reply string
			want        errs.CodeError
		}{
			{"business error", refuseReply, errs.NewCodeError(5001, "blocked word")},
			{"new content is not JSON", `{"content":"plain text"}`, errs.ErrArgs},
		} {
			t.Run(sc.name+"/"+tt.name, func(t *testing.T) {
				h := newMT(t)
				h.startHook(map[string]string{cbapi.CallbackBeforeMsgModifyCommand: tt.reply})
				h.s.config.WebhooksConfig.BeforeMsgModify = config.BeforeConfig{Enable: true, Timeout: 5}
				_, err := h.s.SendMsg(h.ctx("alice"), sc.req())
				require.True(t, tt.want.Is(err), "%v", err)
				require.Empty(t, h.store.queuedMsgs())
			})
		}
	}
}

func TestWebhookBeforeMsgModify_DeniedType(t *testing.T) {
	h := newMT(t)
	hook := h.startHook(map[string]string{cbapi.CallbackBeforeMsgModifyCommand: refuseReply})
	h.s.config.WebhooksConfig.BeforeMsgModify = config.BeforeConfig{Enable: true, Timeout: 5, DeniedTypes: []int32{constant.Text}}
	_, err := h.s.SendMsg(h.ctx("alice"), singleReq("alice", "bob"))
	require.NoError(t, err)
	require.Empty(t, h.called(hook, cbapi.CallbackBeforeMsgModifyCommand))
}

// KNOWN ISSUE, current behavior. The offline push info of the reply is copied into the struct of the message. Most
// messages have none, so this dereferences nil and the request fails with a panic. It should set the field instead.
func TestKnownIssue_ModifyOfflinePushInfoPanicsWhenMessageHasNone(t *testing.T) {
	h := newMT(t)
	h.startHook(map[string]string{cbapi.CallbackBeforeMsgModifyCommand: `{"offlinePushInfo":{"title":"T"}}`})
	h.s.config.WebhooksConfig.BeforeMsgModify = config.BeforeConfig{Enable: true, Timeout: 5}
	require.Panics(t, func() { _, _ = h.s.SendMsg(h.ctx("alice"), singleReq("alice", "bob")) })
	require.Empty(t, h.store.queuedMsgs())
}

func TestGetContent(t *testing.T) {
	tips, err := proto.Marshal(&sdkws.TipsComm{JsonDetail: `{"a":1}`})
	require.NoError(t, err)
	for _, tt := range []struct {
		contentType int32
		content     []byte
		want        string
	}{
		{constant.Text, []byte("hi"), "hi"},
		{constant.NotificationBegin - 1, []byte("hi"), "hi"},
		{constant.NotificationBegin, tips, `{"a":1}`},
		{constant.NotificationEnd, tips, `{"a":1}`},
		{constant.NotificationEnd + 1, []byte("hi"), "hi"},
		{constant.NotificationBegin, nil, ""},
	} {
		require.Equal(t, tt.want, GetContent(&sdkws.MsgData{ContentType: tt.contentType, Content: tt.content}), tt.contentType)
	}
}
