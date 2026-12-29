package body

import (
	"encoding/json"
	"testing"

	"github.com/openimsdk/protocol/constant"
	"github.com/stretchr/testify/require"
)

func bodyJSON(t *testing.T, v any) string {
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return string(data)
}

func TestPlatform_CollectsEachPlatformOnce(t *testing.T) {
	var p Platform
	for _, set := range []func() error{p.SetIOS, p.SetAndroid, p.SetIOS, p.SetQuickApp, p.SetWindowsPhone} {
		require.NoError(t, set())
	}
	require.Equal(t, `["ios","android","quickapp","winphone"]`, bodyJSON(t, p.Os))
}

func TestPlatform_RejectsUnknownAndMixingWithAll(t *testing.T) {
	var p Platform
	require.Error(t, p.Set("fridge"))
	require.Nil(t, p.Os)
	p.SetAll()
	require.Equal(t, "all", p.Os)
	require.Error(t, p.SetIOS())
	require.Equal(t, "all", p.Os)
}

func TestPlatform_SetPlatformByOpenIMName(t *testing.T) {
	for name, want := range map[string]string{
		constant.AndroidPlatformStr: `["android"]`,
		constant.IOSPlatformStr:     `["ios"]`,
		constant.WebPlatformStr:     `null`,
	} {
		var p Platform
		err := p.SetPlatform(name)
		require.Equal(t, want == `null`, err != nil, name)
		require.Equal(t, want, bodyJSON(t, p.Os), name)
	}
}

func TestAudience_CombinesConditions(t *testing.T) {
	var a Audience
	a.SetTag([]string{"t"})
	a.SetTagAnd([]string{"and"})
	a.SetTagNot([]string{"not"})
	a.SetAlias([]string{"old"})
	a.SetAlias([]string{"alice"}) // the last value wins
	a.SetRegistrationId([]string{"r"})
	require.JSONEq(t, `{"tag":["t"],"tag_and":["and"],"tag_not":["not"],"alias":["alice"],"registration_id":["r"]}`, bodyJSON(t, a.Object))
	a.SetAll()
	require.Equal(t, `"all"`, bodyJSON(t, a.Object))
}

func TestMessage_Fields(t *testing.T) {
	var m Message
	m.SetMsgContent("c")
	require.JSONEq(t, `{"msg_content":"c"}`, bodyJSON(t, m))
	m.SetTitle("t")
	m.SetContentType("text")
	m.SetExtras("a", 1)
	m.SetExtras("b", "x")
	require.JSONEq(t, `{"msg_content":"c","title":"t","content_type":"text","extras":{"a":1,"b":"x"}}`, bodyJSON(t, m))
}
