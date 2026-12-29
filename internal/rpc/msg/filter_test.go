package msg

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/protocol/constant"
)

func TestFilterMsg(t *testing.T) {
	for _, tt := range []struct {
		name        string
		contentType int32
		attention   []string
		denied      []int32
		want        bool
	}{
		{"no limits", constant.Text, nil, nil, true},
		{"watched receiver", constant.Text, []string{"carol", "bob"}, nil, true},
		{"other receiver", constant.Text, []string{"carol"}, nil, false},
		{"denied type", constant.Text, nil, []int32{constant.Picture, constant.Text}, false},
		{"other type is denied", constant.Text, nil, []int32{constant.Picture}, true},
		{"watched receiver, denied type", constant.Text, []string{"bob"}, []int32{constant.Text}, false},
		{"typing", constant.Typing, nil, nil, false},
		{"below notifications", constant.NotificationBegin - 1, nil, nil, true},
		{"first notification", constant.NotificationBegin, nil, nil, false},
		{"last notification", constant.NotificationEnd, nil, nil, false},
		{"above notifications", constant.NotificationEnd + 1, nil, nil, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := singleReq("alice", "bob")
			req.MsgData.ContentType = tt.contentType
			require.Equal(t, tt.want, filterAfterMsg(req, &config.AfterConfig{AttentionIds: tt.attention, DeniedTypes: tt.denied}))
			if tt.attention == nil { // webhooks before sending have no such option
				require.Equal(t, tt.want, filterBeforeMsg(req, &config.BeforeConfig{DeniedTypes: tt.denied}))
			}
		})
	}
}

func TestIsInInterval(t *testing.T) {
	interval := []string{"1", "100", "200-500", "x", "7-y", "z-9", "1-2-3"}
	for data, want := range map[int32]bool{
		0: false, 1: true, 2: false, 7: false, 9: false, 99: false, 100: true, 101: false, 199: false, 200: true, 350: true, 500: true, 501: false,
	} {
		require.Equal(t, want, isInInterval(data, interval), data)
	}
	require.False(t, isInInterval(1, nil))
}
