package msg

import (
	"testing"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/protocol/constant"
	pbchat "github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
)

func TestFilterAfterMsg_AttentionIDs(t *testing.T) {
	after := &config.AfterConfig{AttentionIds: []string{"bob", "g1"}}
	for name, tt := range map[string]struct {
		msg  *sdkws.MsgData
		want bool
	}{
		"listed user":             {&sdkws.MsgData{SessionType: constant.SingleChatType, RecvID: "bob"}, true},
		"other user":              {&sdkws.MsgData{SessionType: constant.SingleChatType, RecvID: "carol"}, false},
		"listed group":            {&sdkws.MsgData{SessionType: constant.ReadGroupChatType, GroupID: "g1"}, true},
		"other group":             {&sdkws.MsgData{SessionType: constant.ReadGroupChatType, GroupID: "g2"}, false},
		"receiver of a group":     {&sdkws.MsgData{SessionType: constant.ReadGroupChatType, GroupID: "g2", RecvID: "bob"}, false},
		"group ID in a user chat": {&sdkws.MsgData{SessionType: constant.SingleChatType, RecvID: "carol", GroupID: "g1"}, false},
	} {
		tt.msg.ContentType = constant.Text
		if got := filterAfterMsg(&pbchat.SendMsgReq{MsgData: tt.msg}, after); got != tt.want {
			t.Errorf("%s: got %v, want %v", name, got, tt.want)
		}
	}
}
