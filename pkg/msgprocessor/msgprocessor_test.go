package msgprocessor

import (
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/sdkws"
)

func TestConversationIDByMsg(t *testing.T) {
	for _, tt := range []struct {
		name               string
		msg                *sdkws.MsgData
		chat, notification string
	}{
		{"single", &sdkws.MsgData{SessionType: constant.SingleChatType, SendID: "b", RecvID: "a"}, "si_a_b", "n_a_b"},
		{"single, other direction", &sdkws.MsgData{SessionType: constant.SingleChatType, SendID: "a", RecvID: "b"}, "si_a_b", "n_a_b"},
		{"single, to oneself", &sdkws.MsgData{SessionType: constant.SingleChatType, SendID: "a", RecvID: "a"}, "si_a_a", "n_a_a"},
		{"IDs are sorted as text", &sdkws.MsgData{SessionType: constant.SingleChatType, SendID: "9", RecvID: "10"}, "si_10_9", "n_10_9"},
		{"old group", &sdkws.MsgData{SessionType: constant.WriteGroupChatType, SendID: "a", GroupID: "g"}, "g_g", "n_g"},
		{"group", &sdkws.MsgData{SessionType: constant.ReadGroupChatType, SendID: "a", GroupID: "g"}, "sg_g", "n_g"},
		{"notification account", &sdkws.MsgData{SessionType: constant.NotificationChatType, SendID: "system", RecvID: "a"}, "sn_a_system", "n_a_system"},
		{"unknown session", &sdkws.MsgData{SessionType: 99, SendID: "a", RecvID: "b", GroupID: "g"}, "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.chat, GetChatConversationIDByMsg(tt.msg))
			require.Equal(t, tt.notification, GetNotificationConversationIDByMsg(tt.msg))
			for option, want := range map[string]string{"missing": tt.chat, "true": tt.chat, "false": tt.notification} {
				tt.msg.Options = nil
				if option != "missing" {
					tt.msg.Options = map[string]bool{constant.IsNotNotification: option == "true"}
				}
				require.Equal(t, want, GetConversationIDByMsg(tt.msg), option)
				require.Equal(t, option == "false", IsNotificationByMsg(tt.msg))
			}
		})
	}
}

func TestGetConversationIDBySessionType(t *testing.T) {
	for _, tt := range []struct {
		name        string
		sessionType int
		ids         []string
		want        string
	}{
		{"single", constant.SingleChatType, []string{"b", "a"}, "si_a_b"},
		{"old group", constant.WriteGroupChatType, []string{"g"}, "g_g"},
		{"group", constant.ReadGroupChatType, []string{"g"}, "sg_g"},
		{"notification account", constant.NotificationChatType, []string{"system", "a"}, "sn_a_system"},
		{"unknown session", 99, []string{"a"}, ""},
		{"no IDs", constant.SingleChatType, nil, ""},
		{"three IDs", constant.SingleChatType, []string{"a", "b", "c"}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, GetConversationIDBySessionType(tt.sessionType, tt.ids...))
		})
	}
}

// KNOWN ISSUE, current behavior. IDs are joined with "_", and user IDs may contain it, so two different chats can get
// the same conversation ID. A group ID like "a_b" shares its notifications with the single chat of a and b in the same
// way. Either "_" has to be refused when users and groups are created, or it has to be escaped here.
func TestKnownIssue_UnderscoreMakesConversationIDsCollide(t *testing.T) {
	single := func(a, b string) string {
		return GetConversationIDByMsg(&sdkws.MsgData{SessionType: constant.SingleChatType, SendID: a, RecvID: b})
	}
	require.Equal(t, single("a_b", "c"), single("a", "b_c"))
	require.Equal(t, GetNotificationConversationIDByMsg(&sdkws.MsgData{SessionType: constant.SingleChatType, SendID: "a", RecvID: "b"}),
		GetNotificationConversationIDByMsg(&sdkws.MsgData{SessionType: constant.ReadGroupChatType, GroupID: "a_b"}))
}

func TestConversationIDKind(t *testing.T) {
	for id, want := range map[string][2]bool{ // group, notification
		"si_a_b": {false, false}, "sn_a_b": {false, false}, "sg_g": {true, false}, "g_g": {true, false},
		"n_a_b": {false, true}, "n_g": {false, true}, "": {false, false}, "sg": {false, false}, "x_sg_g": {false, false},
	} {
		require.Equal(t, want, [2]bool{IsGroupConversationID(id), IsNotification(id)}, id)
	}
}

func TestMsgBySeq(t *testing.T) {
	msgs := []*sdkws.MsgData{{Seq: 3}, {Seq: 1}, {Seq: 2}}
	sort.Sort(MsgBySeq(msgs))
	require.Equal(t, []int64{1, 2, 3}, []int64{msgs[0].Seq, msgs[1].Seq, msgs[2].Seq})
	sort.Sort(MsgBySeq(nil))
}

func TestPbString(t *testing.T) {
	s, err := Pb2String(&sdkws.MsgData{SendID: "a", Seq: 7})
	require.NoError(t, err)
	var got sdkws.MsgData
	require.NoError(t, String2Pb(s, &got))
	require.Equal(t, "a", got.SendID)
	require.Equal(t, int64(7), got.Seq)
	require.Error(t, String2Pb("\xff", &got))
	_, err = Pb2String(&sdkws.MsgData{SendID: "\xff"}) // not valid UTF-8
	require.Error(t, err)
}

func TestNewOptions_OnlySenderSyncIsOn(t *testing.T) {
	require.Equal(t, Options{
		constant.IsNotNotification: false, constant.IsSendMsg: false, constant.IsHistory: false, constant.IsPersistent: false,
		constant.IsOfflinePush: false, constant.IsUnreadCount: false, constant.IsConversationUpdate: false, constant.IsSenderSync: true,
		constant.IsNotPrivate: false, constant.IsSenderConversationUpdate: false, constant.IsReactionFromCache: false,
	}, NewOptions())
}

func TestOptions(t *testing.T) {
	for key, tt := range map[string]struct {
		on, off OptionsOpt
		get     func(Options) bool
	}{
		constant.IsNotNotification:          {WithNotNotification(true), WithNotNotification(false), Options.IsNotNotification},
		constant.IsSendMsg:                  {WithSendMsg(true), WithSendMsg(false), Options.IsSendMsg},
		constant.IsHistory:                  {WithHistory(true), WithHistory(false), Options.IsHistory},
		constant.IsPersistent:               {WithPersistent(), nil, Options.IsPersistent},
		constant.IsOfflinePush:              {WithOfflinePush(true), WithOfflinePush(false), Options.IsOfflinePush},
		constant.IsUnreadCount:              {WithUnreadCount(true), WithUnreadCount(false), Options.IsUnreadCount},
		constant.IsConversationUpdate:       {WithConversationUpdate(), nil, Options.IsConversationUpdate},
		constant.IsSenderSync:               {WithSenderSync(), nil, Options.IsSenderSync},
		constant.IsNotPrivate:               {WithNotPrivate(), nil, Options.IsNotPrivate},
		constant.IsSenderConversationUpdate: {WithSenderConversationUpdate(), nil, Options.IsSenderConversationUpdate},
		constant.IsReactionFromCache:        {WithReactionFromCache(), nil, Options.IsReactionFromCache},
	} {
		t.Run(key, func(t *testing.T) {
			require.True(t, tt.get(nil), "clients leave out what is on")
			require.True(t, tt.get(Options{key: true}))
			require.False(t, tt.get(Options{key: false}))
			require.Equal(t, Options{key: true}, WithOptions(Options{}, tt.on))
			require.True(t, NewOptions(tt.on)[key])
			if tt.off != nil {
				require.Equal(t, Options{key: false}, WithOptions(Options{key: true}, tt.off))
			}
		})
	}
}
