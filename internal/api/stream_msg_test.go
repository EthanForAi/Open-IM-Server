package api

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/msg"
)

const streamPath = "/msg/append_stream_msg"

var streamHeader = map[string]string{"token": "bot-token", "operationID": "op", "conversationID": "si_a_b", "clientMsgID": "c1"}

// streamed joins the packets and checks that their indexes follow each other.
func streamed(t *testing.T, calls []apiCall) (text string, ends int) {
	t.Helper()
	index := 0
	for i, c := range calls {
		req := c.req.(*msg.AppendStreamMsgReq)
		assert.Equal(t, "si_a_b", req.ConversationID)
		assert.Equal(t, "c1", req.ClientMsgID)
		assert.EqualValues(t, index, req.StartIndex)
		index += len(req.Packets)
		text += strings.Join(req.Packets, "")
		if req.End {
			ends++
			assert.Equal(t, len(calls)-1, i, "end comes last")
		}
	}
	return text, ends
}

func TestPutStream_AppendsTheBodyInOrder(t *testing.T) {
	for name, body := range map[string]string{
		"empty": "", "short": "hello", "one buffer": strings.Repeat("a", 256), "one more byte": strings.Repeat("a", 257),
		"many buffers": strings.Repeat("0123456789", 300), "wide characters": strings.Repeat("\u4e2d\u6587", 10),
	} {
		t.Run(name, func(t *testing.T) {
			r, reg := newAPIRouter(t, apiTestConfig())
			got := serveAPI(r, http.MethodPut, streamPath, streamHeader, strings.NewReader(body))
			require.Zero(t, got.ErrCode, got.raw)
			text, ends := streamed(t, reg.calls)
			assert.Equal(t, body, text)
			assert.Equal(t, 1, ends)
			assert.Equal(t, "bot", reg.calls[0].opUserID)
		})
	}
}

func TestPutStream_ParametersFromQuery(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	got := serveAPI(r, http.MethodPut, streamPath+"?token=bot-token&operationID=op&conversationID=si_a_b&clientMsgID=c1", nil, strings.NewReader("x"))
	require.Zero(t, got.ErrCode, got.raw)
	text, _ := streamed(t, reg.calls)
	assert.Equal(t, "x", text)
}

func TestPutStream_MissingParametersAndBadToken(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	for key, code := range map[string]int{"operationID": 1001, "conversationID": 1001, "clientMsgID": 1001, "token": 1502} {
		h := map[string]string{}
		for k, v := range streamHeader {
			if k != key {
				h[k] = v
			}
		}
		assert.Equal(t, code, serveAPI(r, http.MethodPut, streamPath, h, strings.NewReader("x")).ErrCode, "without "+key)
	}
	h := map[string]string{"token": "forged", "operationID": "op", "conversationID": "c", "clientMsgID": "m"}
	assert.Equal(t, 1502, serveAPI(r, http.MethodPut, streamPath, h, strings.NewReader("x")).ErrCode)
	assert.Empty(t, reg.calls)
}

func TestPutStream_RetriesWithoutLosingPackets(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	var accepted []apiCall
	n := 0
	reg.on("AppendStreamMsg", func(req, _ proto.Message) error {
		if n++; n == 1 {
			return errAPIDownstream
		}
		accepted = append(accepted, apiCall{req: proto.Clone(req)})
		return nil
	})
	body := strings.Repeat("0123456789", 60)
	require.Zero(t, serveAPI(r, http.MethodPut, streamPath, streamHeader, strings.NewReader(body)).ErrCode)
	text, ends := streamed(t, accepted)
	assert.Equal(t, body, text)
	assert.Equal(t, 1, ends)
}

func TestPutStream_PermanentErrorsAreReturned(t *testing.T) {
	for code, err := range map[int]error{servererrs.RecordNotFoundError: servererrs.ErrRecordNotFound.Wrap(), servererrs.NoPermissionError: servererrs.ErrNoPermission.Wrap()} {
		r, reg := newAPIRouter(t, apiTestConfig())
		reg.on("AppendStreamMsg", func(_, _ proto.Message) error { return err })
		assert.Equal(t, code, serveAPI(r, http.MethodPut, streamPath, streamHeader, strings.NewReader("x")).ErrCode)
		assert.LessOrEqual(t, len(reg.calls), 10)
	}
}

func TestPutStream_InterruptedUploadIsNotFinished(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	body := io.MultiReader(strings.NewReader("half"), iotest.ErrReader(errors.New("connection reset")))
	assert.Equal(t, 1001, serveAPI(r, http.MethodPut, streamPath, streamHeader, body).ErrCode)
	_, ends := streamed(t, reg.calls)
	assert.Zero(t, ends, "the message must not be marked as finished")
}

func TestUTF8Reader_NeverSplitsACharacter(t *testing.T) {
	r := NewUTF8Reader(iotest.OneByteReader(strings.NewReader("a\u4e2d\u00e9\U0001f600b")))
	b := make([]byte, 16)
	var parts []string
	for {
		n, err := r.Read(b)
		if err != nil {
			assert.Equal(t, io.EOF, err)
			break
		}
		parts = append(parts, string(b[:n]))
	}
	assert.Equal(t, []string{"a", "\u4e2d", "\u00e9", "\U0001f600", "b"}, parts)
}

func TestPutStream_WideTextLongerThanTheBuffer(t *testing.T) {
	for _, n := range []int{85, 86, 256, 5000} {
		r, reg := newAPIRouter(t, apiTestConfig())
		require.Zero(t, serveAPI(r, http.MethodPut, streamPath, streamHeader, strings.NewReader(strings.Repeat("\u4e2d", n))).ErrCode)
		text, ends := streamed(t, reg.calls)
		assert.Equal(t, n, strings.Count(text, "\u4e2d"))
		assert.Equal(t, 1, ends)
	}
}

// Everything before the invalid byte is forwarded. Success would hide that the rest is missing.
func TestPutStream_InvalidTextIsRefusedAndNotFinished(t *testing.T) {
	for body, want := range map[string]string{"\xffhello": "", "ok\xffhello": "ok", "end\xe4\xb8": "end"} {
		r, reg := newAPIRouter(t, apiTestConfig())
		assert.Equal(t, 1001, serveAPI(r, http.MethodPut, streamPath, streamHeader, strings.NewReader(body)).ErrCode)
		text, ends := streamed(t, reg.calls)
		assert.Equal(t, want, text)
		assert.Zero(t, ends)
	}
}

// A bot uploads its answer piece by piece in one PUT request. The receivers must see each piece when it arrives.
func TestPutStream_ForwardsEachPieceWhenItArrives(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	forwarded := make(chan string, 10)
	reg.on("AppendStreamMsg", func(req, _ proto.Message) error {
		forwarded <- strings.Join(req.(*msg.AppendStreamMsgReq).Packets, "")
		return nil
	})
	pr, pw := io.Pipe()
	done := make(chan apiReply, 1)
	go func() { done <- serveAPI(r, http.MethodPut, streamPath, streamHeader, pr) }()
	for _, part := range []string{"part one", " part two"} {
		_, err := pw.Write([]byte(part))
		require.NoError(t, err)
		select {
		case got := <-forwarded:
			assert.Equal(t, part, got)
		case <-time.After(10 * time.Second):
			t.Fatal("not forwarded before the upload ended")
		}
	}
	require.NoError(t, pw.Close())
	assert.Zero(t, (<-done).ErrCode)
	text, ends := streamed(t, reg.calls)
	assert.Equal(t, "part one part two", text)
	assert.Equal(t, 1, ends)
}

// Over a real connection the handler can end while the client is still uploading.
func TestPutStream_GivesUpWhileTheClientIsStillSending(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.on("AppendStreamMsg", func(_, _ proto.Message) error { return servererrs.ErrNoPermission.Wrap() })
	srv := httptest.NewServer(r)
	defer srv.Close()
	pr, pw := io.Pipe()
	defer pw.Close()
	req, err := http.NewRequest(http.MethodPut, srv.URL+streamPath, pr)
	require.NoError(t, err)
	for k, v := range streamHeader {
		req.Header.Set(k, v)
	}
	go func() {
		for err := error(nil); err == nil; time.Sleep(time.Millisecond) {
			_, err = pw.Write([]byte("more text"))
		}
	}()
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	assert.Contains(t, string(b), `"errCode":1002`)
}
