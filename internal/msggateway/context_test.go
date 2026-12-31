package msggateway

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
)

func connCtxOf(query url.Values, header http.Header) *UserConnContext {
	req := httptest.NewRequest(http.MethodGet, "/ws?"+query.Encode(), nil)
	for k, v := range header {
		req.Header[k] = v
	}
	return newContext(httptest.NewRecorder(), req)
}

func validConnQuery() url.Values {
	return url.Values{
		"token": {"t"}, "sendID": {"alice"}, "platformID": {"1"}, "operationID": {"op"},
		"compression": {"gzip"}, "sdkType": {"js"}, "sdkVersion": {"3.8"}, "isBackground": {"true"}, "isMsgResp": {"true"},
	}
}

func jsonConnQuery(v any) url.Values {
	b, _ := json.Marshal(v)
	return url.Values{"v": {base64.RawURLEncoding.EncodeToString(b)}}
}

func TestParseConnArgs_QueryAndJSONCarryTheSameFields(t *testing.T) {
	want := UserConnContextInfo{Token: "t", UserID: "alice", PlatformID: 1, OperationID: "op", Compression: "gzip",
		SDKType: "js", SDKVersion: "3.8", SendResponse: true, Background: true}
	for name, q := range map[string]url.Values{"query": validConnQuery(), "json": jsonConnQuery(want)} {
		t.Run(name, func(t *testing.T) {
			c := connCtxOf(q, nil)
			require.NoError(t, c.ParseEssentialArgs())
			assert.Equal(t, want, *c.info)
			assert.Equal(t, "alice", c.GetUserID())
			assert.Equal(t, 1, c.GetPlatformID())
			assert.Equal(t, "op", c.GetOperationID())
			assert.Equal(t, "t", c.GetToken())
			assert.Equal(t, JsSDK, c.GetSDKType())
			assert.Equal(t, "3.8", c.GetSDKVersion())
			assert.True(t, c.GetCompression())
			assert.True(t, c.ShouldSendResp())
			assert.True(t, c.GetBackground())
		})
	}
}

func TestParseConnArgs_Rejections(t *testing.T) {
	cases := map[string]func(url.Values){
		"missing token":           func(q url.Values) { q.Del("token") },
		"missing userID":          func(q url.Values) { q.Del("sendID") },
		"missing operationID":     func(q url.Values) { q.Del("operationID") },
		"missing platformID":      func(q url.Values) { q.Del("platformID") },
		"platformID not a number": func(q url.Values) { q.Set("platformID", "ios") },
		"platformID zero":         func(q url.Values) { q.Set("platformID", "0") },
		"platformID negative":     func(q url.Values) { q.Set("platformID", "-1") },
		"platformID above range":  func(q url.Values) { q.Set("platformID", "13") },
		"missing isBackground":    func(q url.Values) { q.Del("isBackground") },
		"isBackground not a bool": func(q url.Values) { q.Set("isBackground", "maybe") },
		"unknown sdkType":         func(q url.Values) { q.Set("sdkType", "java") },
		"isMsgResp not a bool":    func(q url.Values) { q.Set("isMsgResp", "maybe") },
		"v is not base64":         func(q url.Values) { q.Set("v", "***") },
		"v is not json": func(q url.Values) {
			q.Set("v", base64.RawURLEncoding.EncodeToString([]byte("nope")))
		},
		"v lacks the token": func(q url.Values) {
			q.Set("v", jsonConnQuery(map[string]any{"userID": "alice", "platformID": 1, "operationID": "op"}).Get("v"))
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			q := validConnQuery()
			change(q)
			c := connCtxOf(q, nil)
			err := c.ParseEssentialArgs()
			assert.True(t, servererrs.ErrConnArgsErr.Is(err), "got %v", err)
			assert.Nil(t, c.info, "a rejected request must not leave a usable identity")
		})
	}
}

func TestParseConnArgs_PlatformBoundsAndDefaults(t *testing.T) {
	for _, p := range []string{"1", "12"} {
		q := validConnQuery()
		q.Set("platformID", p)
		assert.NoError(t, connCtxOf(q, nil).ParseEssentialArgs(), p)
	}

	q := validConnQuery()
	for _, k := range []string{"sdkType", "compression", "isMsgResp", "sdkVersion"} {
		q.Del(k)
	}
	c := connCtxOf(q, nil)
	require.NoError(t, c.ParseEssentialArgs())
	assert.Equal(t, GoSDK, c.GetSDKType())
	assert.False(t, c.GetCompression())
	assert.False(t, c.ShouldSendResp())

	// Without the query parameter the header decides.
	c = connCtxOf(q, http.Header{"Compression": {"gzip"}})
	require.NoError(t, c.ParseEssentialArgs())
	assert.True(t, c.GetCompression())

	q.Set("compression", "br")
	c = connCtxOf(q, http.Header{"Compression": {"gzip"}})
	require.NoError(t, c.ParseEssentialArgs())
	assert.False(t, c.GetCompression(), "only gzip is supported")
}

// A browser cannot read the HTTP answer of a failed upgrade, so isMsgResp must be known even if other arguments are bad.
func TestParseConnArgs_IsMsgRespIsKnownForRejectedArguments(t *testing.T) {
	q := validConnQuery()
	q.Set("isMsgResp", "true")
	q.Set("platformID", "ios")
	c := connCtxOf(q, nil)
	require.Error(t, c.ParseEssentialArgs())
	assert.True(t, c.ShouldSendResp())

	c = connCtxOf(jsonConnQuery(map[string]any{"sendResponse": true}), nil)
	require.Error(t, c.ParseEssentialArgs())
	assert.True(t, c.ShouldSendResp())

	q.Del("isMsgResp")
	c = connCtxOf(q, nil)
	require.Error(t, c.ParseEssentialArgs())
	assert.False(t, c.ShouldSendResp())
}

func TestConnContext_ValuesReachTheRPCLayer(t *testing.T) {
	c := connCtxOf(validConnQuery(), http.Header{"X-Forwarded-For": {"1.2.3.4"}})
	require.NoError(t, c.ParseEssentialArgs())
	assert.Equal(t, "alice", mcontext.GetOpUserID(c))
	assert.Equal(t, "op", mcontext.GetOperationID(c))
	assert.Equal(t, c.ConnID, mcontext.GetConnID(c))
	assert.Equal(t, 1, c.Value(constant.OpUserPlatform))
	assert.Equal(t, "192.0.2.1:1234_1.2.3.4", mcontext.GetRemoteAddr(c))
	assert.Equal(t, "3.8", c.Value(SDKVersion))
	assert.Equal(t, "", c.Value("other"))
	assert.Nil(t, c.Done())
	assert.NoError(t, c.Err())
	_, ok := c.Deadline()
	assert.False(t, ok)
}

func TestConnContext_AccessorsBeforeParsing(t *testing.T) {
	c := connCtxOf(url.Values{}, nil)
	assert.Empty(t, c.GetUserID())
	assert.Zero(t, c.GetPlatformID())
	assert.Empty(t, c.GetToken())
	assert.Empty(t, c.GetOperationID())
	assert.Equal(t, GoSDK, c.GetSDKType())
	assert.Empty(t, c.GetSDKVersion())
	assert.False(t, c.GetCompression() || c.ShouldSendResp() || c.GetBackground())

	c.SetToken("t2")
	c.SetOperationID("op2")
	assert.Equal(t, "t2", c.GetToken())
	assert.Equal(t, "op2", c.GetOperationID())

	rec := httptest.NewRecorder()
	c.RespWriter = rec
	c.SetHeader("X-A", "1")
	c.ErrReturn("denied", http.StatusForbidden)
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Equal(t, "1", rec.Header().Get("X-A"))
}

func TestHTTPError_CarriesTheErrorCode(t *testing.T) {
	rec := httptest.NewRecorder()
	httpError(&UserConnContext{RespWriter: rec, info: &UserConnContextInfo{}}, errs.ErrTokenExpired.Wrap())
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), `"errCode":1501`)
}
