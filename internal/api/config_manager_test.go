package api

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/discovery/etcd"
	"github.com/openimsdk/protocol/constant"
)

type etcdPut struct{ key, value string }

// apiEtcd is an in-memory etcd. Every write is also sent to puts.
type apiEtcd struct {
	clientv3.KV
	data map[string]string
	puts chan etcdPut
	err  error
}

func newAPIEtcd() *apiEtcd { return &apiEtcd{data: map[string]string{}, puts: make(chan etcdPut, 100)} }

func (e *apiEtcd) Put(_ context.Context, key, val string, _ ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	if e.err != nil {
		return nil, e.err
	}
	e.puts <- etcdPut{key, val}
	return &clientv3.PutResponse{}, nil
}

func (e *apiEtcd) Get(_ context.Context, key string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if e.err != nil {
		return nil, e.err
	}
	v, ok := e.data[key]
	if !ok {
		return &clientv3.GetResponse{}, nil
	}
	return &clientv3.GetResponse{Count: 1, Kvs: []*mvccpb.KeyValue{{Key: []byte(key), Value: []byte(v)}}}, nil
}

func (e *apiEtcd) Txn(context.Context) clientv3.Txn { return &apiTxn{e: e} }

type apiTxn struct {
	clientv3.Txn
	e   *apiEtcd
	ops []clientv3.Op
}

func (x *apiTxn) Then(ops ...clientv3.Op) clientv3.Txn { x.ops = append(x.ops, ops...); return x }

func (x *apiTxn) Commit() (*clientv3.TxnResponse, error) {
	if x.e.err != nil {
		return nil, x.e.err
	}
	for _, op := range x.ops {
		x.e.puts <- etcdPut{string(op.KeyBytes()), string(op.ValueBytes())}
	}
	return &clientv3.TxnResponse{Succeeded: true}, nil
}

// newAPIConfigManager serves the endpoints of a ConfigManager that runs with etcd, as an admin.
func newAPIConfigManager(t *testing.T) (*ConfigManager, *apiEtcd, *gin.Engine) {
	t.Helper()
	e := newAPIEtcd()
	cfg := &config.AllConfig{}
	cfg.Discovery.Enable = config.ETCD
	cm := NewConfigManager([]string{"admin"}, cfg, &clientv3.Client{KV: e}, t.TempDir())
	r := gin.New()
	r.Use(func(c *gin.Context) {
		c.Set(constant.OpUserID, "admin")
		c.Set(authverify.CtxAdminUserIDsKey, []string{"admin"})
	}, cm.CheckAdmin)
	r.POST("/get", cm.GetConfig)
	r.POST("/set", cm.SetConfig)
	r.POST("/sets", cm.SetConfigs)
	r.POST("/reset", cm.ResetConfig)
	r.POST("/enable", cm.SetEnableConfigManager)
	r.POST("/enabled", cm.GetEnableConfigManager)
	r.POST("/restart", cm.Restart)
	return cm, e, r
}

func nextPut(t *testing.T, e *apiEtcd) etcdPut {
	t.Helper()
	select {
	case p := <-e.puts:
		return p
	case <-time.After(10 * time.Second):
		t.Fatal("nothing was written to etcd")
		return etcdPut{}
	}
}

func TestConfigEndpoints_AdminOnly(t *testing.T) {
	r, _ := newAPIRouter(t, apiTestConfig())
	for _, p := range apiHandlers {
		if p == "/restart" || len(p) > 8 && p[:8] == "/config/" {
			got := postAPI(t, r, "alice", p, "{}")
			assert.Equal(t, 1002, got.ErrCode, p)
			assert.Empty(t, got.Data, p)
		}
	}
}

func TestGetConfig_ListAndContent(t *testing.T) {
	cfg := apiTestConfig()
	cfg.API.Api.CompressionLevel = 2
	r, _ := newAPIRouter(t, cfg)
	var list struct{ ConfigNames []string }
	require.NoError(t, json.Unmarshal(postAPI(t, r, "admin", "/config/get_config_list", "{}").Data, &list))
	assert.Len(t, list.ConfigNames, 22)
	for _, name := range list.ConfigNames {
		got := postAPI(t, r, "admin", "/config/get_config", apiJSON{"configName": name})
		require.Zero(t, got.ErrCode, name)
		var text string
		require.NoError(t, json.Unmarshal(got.Data, &text), "the content is JSON inside a string")
		want, _ := json.Marshal(cfg.Name2Config(name))
		assert.JSONEq(t, string(want), text)
	}
	for _, body := range []string{`{"configName":"no-such.yml"}`, "{}", "x"} {
		assert.Equal(t, 1001, postAPI(t, r, "admin", "/config/get_config", body).ErrCode)
	}
}

// changeOneField gives the first field of a simple type another value.
func changeOneField(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			if changeOneField(v.Field(i)) {
				return true
			}
		}
		return false
	case reflect.String:
		v.SetString(v.String() + "x")
	case reflect.Int, reflect.Int64:
		v.SetInt(v.Int() + 1)
	case reflect.Bool:
		v.SetBool(!v.Bool())
	default:
		return false
	}
	return true
}

func TestSetConfig_EveryFile(t *testing.T) {
	cm, e, r := newAPIConfigManager(t)
	for _, name := range cm.config.GetConfigNames() {
		conf := reflect.New(reflect.TypeOf(cm.config.Name2Config(name))).Elem()
		conf.Set(reflect.ValueOf(cm.config.Name2Config(name)))
		same, _ := json.Marshal(conf.Interface())
		require.True(t, changeOneField(conf), name)
		data, _ := json.Marshal(conf.Interface())
		for _, path := range []string{"/set", "/sets"} {
			post := func(data string) apiReply {
				var body any = apiJSON{"configName": name, "data": data}
				if path == "/sets" {
					body = apiJSON{"configs": []any{body}}
				}
				return postAPI(t, r, "admin", path, body)
			}
			got := post(string(same))
			require.Zero(t, got.ErrCode, "%s %s", path, got.raw)
			assert.Empty(t, e.puts, "%s is unchanged: nothing is saved and no service restarts", name)

			got = post(string(data))
			require.Zero(t, got.ErrCode, "%s %s", path, got.raw)
			p := nextPut(t, e)
			assert.Equal(t, "/open-im/config/"+name, p.key)
			assert.JSONEq(t, string(data), p.value)
		}
	}
}

func TestSetConfig_Rejections(t *testing.T) {
	cm, e, r := newAPIConfigManager(t)
	name := cm.config.Log.GetConfigFileName()
	for _, body := range []any{"x", apiJSON{"configName": "no-such.yml", "data": "{}"}, apiJSON{"configName": name, "data": "x"},
		apiJSON{"configName": name, "data": ""}, apiJSON{"configName": name, "data": "null"}} {
		assert.Equal(t, 1001, postAPI(t, r, "admin", "/set", body).ErrCode)
		if m, ok := body.(apiJSON); ok {
			valid := apiJSON{"configName": name, "data": "{}"}
			assert.Equal(t, 1001, postAPI(t, r, "admin", "/sets", apiJSON{"configs": []any{valid, m}}).ErrCode)
		} else {
			assert.Equal(t, 1001, postAPI(t, r, "admin", "/sets", body).ErrCode)
		}
	}
	assert.Zero(t, postAPI(t, r, "admin", "/sets", apiJSON{}).ErrCode)
	assert.Empty(t, e.puts, "one bad file means nothing is written")

	e.err = errAPIDownstream
	cm.config.Log.RemainLogLevel = 6 // so that "{}" is a change
	assert.NotZero(t, postAPI(t, r, "admin", "/set", apiJSON{"configName": name, "data": "{}"}).ErrCode)
	assert.NotZero(t, postAPI(t, r, "admin", "/sets", apiJSON{"configs": []any{apiJSON{"configName": name, "data": "{}"}}}).ErrCode)
}

func TestConfigManager_WithoutEtcd(t *testing.T) {
	r, _ := newAPIRouter(t, apiTestConfig())
	for _, p := range []string{"/config/set_config", "/config/set_enable_config_manager"} {
		got := postAPI(t, r, "admin", p, "{}")
		assert.Equal(t, 500, got.ErrCode)
		assert.Contains(t, got.ErrDlt, "only etcd support")
	}
}

// KNOWN ISSUE, current behavior. Without etcd the client is nil. restart and reset_config do not check this as
// set_config does: they answer success and then panic in a goroutine of their own, which nothing recovers, so the
// whole API process exits. get_enable_config_manager panics too, but inside the request. All of them should answer
// "only etcd support ...". The functions are called directly here, because the goroutine would end the test run.
func TestKnownIssue_RestartAndResetPanicWithoutEtcd(t *testing.T) {
	cfg := apiTestConfig()
	cm := NewConfigManager(nil, &cfg.AllConfig, nil, t.TempDir())
	assert.Panics(t, func() { cm.restart(&gin.Context{}) })
	assert.Panics(t, func() { _ = cm.resetConfig(&gin.Context{}, true) })

	r, _ := newAPIRouter(t, cfg)
	assert.Equal(t, http.StatusInternalServerError, postAPI(t, r, "admin", "/config/get_enable_config_manager", "{}").status)
}

func TestResetConfig_WritesOnlyChangedFiles(t *testing.T) {
	cm, e, r := newAPIConfigManager(t)
	discovery, log := cm.config.Discovery.GetConfigFileName(), cm.config.Log.GetConfigFileName()
	require.NoError(t, os.WriteFile(filepath.Join(cm.configPath, discovery), []byte("enable: etcd\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(cm.configPath, log), []byte("remainLogLevel: 6\n"), 0o600))
	require.Zero(t, postAPI(t, r, "admin", "/reset", "{}").ErrCode)
	p := nextPut(t, e)
	assert.Equal(t, etcd.BuildKey(log), p.key)
	assert.Contains(t, p.value, "6")
	assert.Empty(t, e.puts, "unchanged and unreadable files are left out")

	c := &gin.Context{}
	e.err = errAPIDownstream
	assert.ErrorIs(t, cm.resetConfig(c, true), errAPIDownstream)
	cm.config.Log.RemainLogLevel = 6
	assert.NoError(t, cm.resetConfig(c, true), "nothing to write")
}

func TestRestart_TellsTheServicesThroughEtcd(t *testing.T) {
	_, e, r := newAPIConfigManager(t)
	before := time.Now().Unix()
	require.Zero(t, postAPI(t, r, "admin", "/restart", "{}").ErrCode)
	assert.Empty(t, e.puts, "the answer is sent first")
	p := nextPut(t, e)
	assert.Equal(t, etcd.BuildKey(etcd.RestartKey), p.key)
	at, err := strconv.ParseInt(p.value, 10, 64)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, at, before)
}

func TestEnableConfigManager(t *testing.T) {
	key := etcd.BuildKey(etcd.EnableConfigCenterKey)
	enabled := func(r http.Handler) string { return string(postAPI(t, r, "admin", "/enabled", "{}").Data) }

	t.Run("state", func(t *testing.T) {
		_, e, r := newAPIConfigManager(t)
		assert.JSONEq(t, `{"enable":false}`, enabled(r))
		e.data[key] = etcd.Disable
		assert.JSONEq(t, `{"enable":false}`, enabled(r))
		e.data[key] = etcd.Enable
		assert.JSONEq(t, `{"enable":true}`, enabled(r))
	})
	t.Run("switching on also uploads the files", func(t *testing.T) {
		cm, e, r := newAPIConfigManager(t)
		file := cm.config.Discovery.GetConfigFileName()
		require.NoError(t, os.WriteFile(filepath.Join(cm.configPath, file), []byte("enable: etcd\n"), 0o600))
		require.Zero(t, postAPI(t, r, "admin", "/enable", apiJSON{"enable": true}).ErrCode)
		got := []etcdPut{nextPut(t, e), nextPut(t, e)}
		assert.True(t, slices.Contains(got, etcdPut{key, etcd.Enable}))
		assert.True(t, slices.ContainsFunc(got, func(p etcdPut) bool { return p.key == etcd.BuildKey(file) }), "even without a change")
	})
	t.Run("on again or off only sets the flag", func(t *testing.T) {
		_, e, r := newAPIConfigManager(t)
		e.data[key] = etcd.Enable
		for enable, want := range map[bool]string{true: etcd.Enable, false: etcd.Disable} {
			require.Zero(t, postAPI(t, r, "admin", "/enable", apiJSON{"enable": enable}).ErrCode)
			assert.Equal(t, etcdPut{key, want}, nextPut(t, e))
		}
	})
	t.Run("errors", func(t *testing.T) {
		_, e, r := newAPIConfigManager(t)
		assert.Equal(t, 1001, postAPI(t, r, "admin", "/enable", "x").ErrCode)
		e.err = errAPIDownstream
		assert.Equal(t, 500, postAPI(t, r, "admin", "/enable", "{}").ErrCode)
		assert.Equal(t, 500, postAPI(t, r, "admin", "/enabled", "{}").ErrCode)
	})
}
