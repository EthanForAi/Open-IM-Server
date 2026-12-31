package offlinepush

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/dummy"
	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/getui"
	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/jpush"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
)

func TestNewOfflinePusher_ChoosesTheConfiguredVendor(t *testing.T) {
	for enable, want := range map[string]OfflinePusher{
		"getui":   &getui.Client{},
		"GeTui":   &getui.Client{},
		"jpush":   &jpush.JPush{},
		"JPUSH":   &jpush.JPush{},
		"":        &dummy.Dummy{},
		"unknown": &dummy.Dummy{},
	} {
		t.Run(enable, func(t *testing.T) {
			got, err := NewOfflinePusher(&config.Push{Enable: enable}, nil, "")
			require.NoError(t, err)
			require.IsType(t, want, got)
		})
	}
}

func TestNewOfflinePusher_BrokenFcmConfigStopsTheStart(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "broken.json"), []byte("not json"), 0o600))
	for name, file := range map[string]string{"no config": "", "missing file": "none.json", "broken file": "broken.json"} {
		t.Run(name, func(t *testing.T) {
			conf := &config.Push{Enable: "FCM"}
			conf.FCM.FilePath = file
			_, err := NewOfflinePusher(conf, nil, dir)
			require.Error(t, err)
		})
	}
}
