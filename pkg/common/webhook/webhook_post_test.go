package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq/memamq"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/callbackstruct"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
)

const postCommand = "callbackTestCommand"

type postRecord struct {
	path, key, operationID, contentType string
	body                                callbackstruct.CommonCallbackReq
}

// newPostServer answers every request with status and body and records what it received.
func newPostServer(t *testing.T, status int, body string) (*httptest.Server, chan postRecord) {
	records := make(chan postRecord, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := postRecord{
			path:        r.URL.Path,
			key:         r.URL.Query().Get(Key),
			operationID: r.Header.Get(constant.OperationID),
			contentType: r.Header.Get("Content-Type"),
		}
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &rec.body)
		records <- rec
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, records
}

func postCtx() context.Context {
	return mcontext.SetOperationID(context.Background(), "op-1")
}

func postReq() *callbackstruct.CommonCallbackReq {
	return &callbackstruct.CommonCallbackReq{CallbackCommand: postCommand, SendID: "alice", Content: "hi"}
}

func receiveRecord(t *testing.T, records chan postRecord) postRecord {
	t.Helper()
	select {
	case rec := <-records:
		return rec
	case <-time.After(3 * time.Second):
		t.Fatal("the webhook was not called")
		return postRecord{}
	}
}

func TestSyncPost_SendsRequestAndReadsResponse(t *testing.T) {
	srv, records := newPostServer(t, http.StatusOK, `{"actionCode":0,"nextCode":0,"userIDList":["bob"]}`)
	resp := &callbackstruct.CallbackBeforePushResp{}
	require.NoError(t, NewWebhookClient(srv.URL).SyncPost(postCtx(), postCommand, postReq(), resp, &config.BeforeConfig{Timeout: 3}))

	rec := receiveRecord(t, records)
	require.Equal(t, "/"+postCommand, rec.path)
	require.Equal(t, "op-1", rec.operationID)
	require.Equal(t, "application/json; charset=utf-8", rec.contentType)
	require.Equal(t, *postReq(), rec.body)
	require.Equal(t, []string{"bob"}, resp.UserIDs)
}

func TestSyncPost_ResponseDecidesTheResult(t *testing.T) {
	tests := []struct {
		name, body string
		wantCode   int // 0: allowed
		wantMsg    string
	}{
		{"allowed", `{"actionCode":0,"nextCode":0}`, 0, ""},
		{"empty object allows", `{}`, 0, ""},
		{"rejected with its own code", `{"actionCode":0,"nextCode":1,"errCode":5001,"errMsg":"not allowed","errDlt":"rule 7"}`, 5001, "not allowed"},
		{"nextCode is ignored when actionCode reports a failure", `{"actionCode":1,"nextCode":1,"errCode":5001}`, 0, ""},
		{"not json", `<html>`, servererrs.DataError, ""},
		{"empty body", ``, servererrs.DataError, ""},
		{"wrong field type", `{"actionCode":"x"}`, servererrs.DataError, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, _ := newPostServer(t, http.StatusOK, tt.body)
			err := NewWebhookClient(srv.URL).SyncPost(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, &config.BeforeConfig{Timeout: 3})
			if tt.wantCode == 0 {
				require.NoError(t, err)
				return
			}
			var code errs.CodeError
			require.True(t, errors.As(errs.Unwrap(err), &code), "%v", err)
			require.Equal(t, tt.wantCode, code.Code())
			if tt.wantMsg != "" {
				require.Equal(t, tt.wantMsg, code.Msg())
				require.Equal(t, "rule 7", code.Detail())
			}
		})
	}
}

func TestSyncPost_UnreachableServerIsANetworkError(t *testing.T) {
	srv, _ := newPostServer(t, http.StatusOK, `{}`)
	srv.Close()
	err := NewWebhookClient(srv.URL).SyncPost(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, &config.BeforeConfig{Timeout: 1})
	require.True(t, servererrs.ErrNetwork.Is(err), "%v", err)
}

func TestSyncPost_TimesOutAfterTheConfiguredSeconds(t *testing.T) {
	t.Parallel()
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-block }))
	defer srv.Close()
	defer close(block)

	start := time.Now()
	err := NewWebhookClient(srv.URL).SyncPost(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, &config.BeforeConfig{Timeout: 1})
	require.True(t, servererrs.ErrNetwork.Is(err), "%v", err)
	require.InDelta(t, 1, time.Since(start).Seconds(), 0.9)
}

// The request that triggered an "after" webhook is usually finished before the webhook is sent.
func TestAsyncPost_IsSentAfterTheRequestEnded(t *testing.T) {
	srv, records := newPostServer(t, http.StatusOK, `{}`)
	ctx, cancel := context.WithCancel(postCtx())
	cancel()
	NewWebhookClient(srv.URL).AsyncPost(ctx, postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, &config.AfterConfig{Enable: true, Timeout: 3})
	require.Equal(t, "op-1", receiveRecord(t, records).operationID)
}

func TestAsyncPost(t *testing.T) {
	for _, enable := range []bool{true, false} {
		name := "disabled"
		if enable {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			srv, records := newPostServer(t, http.StatusOK, `{}`)
			queue := memamq.NewMemoryQueue(1, 8)
			c := NewWebhookClient(srv.URL, queue)
			after := &config.AfterConfig{Enable: enable, Timeout: 3}
			c.AsyncPost(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, after)
			c.AsyncPostWithQuery(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, after, map[string]string{Key: "a b&c="})
			queue.Stop() // runs what is still queued

			if !enable {
				require.Empty(t, records)
				return
			}
			require.Len(t, records, 2)
			require.Empty(t, (<-records).key)
			second := <-records
			require.Equal(t, "a b&c=", second.key, "query values must be escaped")
			require.Equal(t, "/"+postCommand, second.path)
			require.Equal(t, "op-1", second.operationID)
			require.Equal(t, *postReq(), second.body)
		})
	}
}

func TestAsyncPost_StoppedQueueSendsNothing(t *testing.T) {
	srv, records := newPostServer(t, http.StatusOK, `{}`)
	queue := memamq.NewMemoryQueue(1, 1)
	queue.Stop()
	NewWebhookClient(srv.URL, queue).AsyncPost(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, &config.AfterConfig{Enable: true})
	require.Empty(t, records)
}

func TestPostWithQuery_ReportsFailures(t *testing.T) {
	bad, _ := newPostServer(t, http.StatusOK, `oops`)
	reject, _ := newPostServer(t, http.StatusOK, `{"nextCode":1,"errCode":5002}`)
	closed, _ := newPostServer(t, http.StatusOK, `{}`)
	closed.Close()
	for name, tt := range map[string]struct {
		url  string
		want int
	}{
		"invalid url": {"http://bad host", servererrs.NetworkError},
		"server down": {closed.URL, servererrs.NetworkError},
		"not json":    {bad.URL, servererrs.DataError},
		"rejected":    {reject.URL, 5002},
	} {
		t.Run(name, func(t *testing.T) {
			err := NewWebhookClient(tt.url).postWithQuery(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, 1, map[string]string{Key: "v"})
			var code errs.CodeError
			require.True(t, errors.As(errs.Unwrap(err), &code), "%v", err)
			require.Equal(t, tt.want, code.Code())
		})
	}
}

func TestWithCondition(t *testing.T) {
	failure := errors.New("rejected")
	for name, tt := range map[string]struct {
		enable bool
		calls  int
		want   error
	}{
		"disabled skips the callback":            {false, 0, nil},
		"enabled returns the callback's failure": {true, 1, failure},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			err := WithCondition(context.Background(), &config.BeforeConfig{Enable: tt.enable}, func(context.Context) error {
				calls++
				return failure
			})
			require.Equal(t, tt.want, err)
			require.Equal(t, tt.calls, calls)
		})
	}
}

// KNOWN ISSUE, current behavior.
// config/webhooks.yml ships "failedContinue: true": an unreachable webhook service must not block
// the operation. The option is never read, so the operation fails.
func TestKnownIssue_FailedContinueIsIgnored(t *testing.T) {
	srv, _ := newPostServer(t, http.StatusOK, `{}`)
	srv.Close()
	before := &config.BeforeConfig{Enable: true, Timeout: 1, FailedContinue: true}
	c := NewWebhookClient(srv.URL)
	err := WithCondition(postCtx(), before, func(ctx context.Context) error {
		return c.SyncPost(ctx, postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, before)
	})
	require.True(t, servererrs.ErrNetwork.Is(err), "%v", err)
}

// KNOWN ISSUE, current behavior.
// A 4xx/5xx answer is a failed call and must be reported as one. Only the body is looked at, so an
// error answer with a JSON body counts as "allowed".
func TestKnownIssue_HTTPErrorStatusCountsAsAllowed(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		srv, _ := newPostServer(t, status, `{"error":"broken"}`)
		require.NoError(t, NewWebhookClient(srv.URL).SyncPost(postCtx(), postCommand, postReq(), &callbackstruct.CommonCallbackResp{}, &config.BeforeConfig{Timeout: 3}))
	}
}
