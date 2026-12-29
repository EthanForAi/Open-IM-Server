package msggateway

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncoder_RoundTrip(t *testing.T) {
	in := Req{ReqIdentifier: WSSendMsg, Token: "t", SendID: "alice", OperationID: "op", MsgIncr: "1", Data: []byte{0, 1, 0xff}}
	for name, enc := range map[string]Encoder{"gob": NewGobEncoder(), "json": NewJsonEncoder()} {
		t.Run(name, func(t *testing.T) {
			b, err := enc.Encode(in)
			require.NoError(t, err)
			var out Req
			require.NoError(t, enc.Decode(b, &out))
			assert.Equal(t, in, out)

			for bad, frame := range map[string][]byte{"empty": nil, "garbage": []byte("garbage"), "truncated": b[:len(b)-2]} {
				assert.Error(t, enc.Decode(frame, &Req{}), bad)
			}
			_, err = enc.Encode(make(chan int))
			assert.Error(t, err)
		})
	}
}

func TestReqAndRespString_HideThePayload(t *testing.T) {
	req := &Req{ReqIdentifier: 1003, SendID: "alice", OperationID: "op", MsgIncr: "1", Data: []byte("secret")}
	assert.Contains(t, req.String(), "alice")
	assert.NotContains(t, req.String(), "c2VjcmV0")
	resp := &Resp{ReqIdentifier: 1003, ErrCode: 7, ErrMsg: "bad", Data: []byte("secret")}
	assert.Contains(t, resp.String(), "bad")
	assert.NotContains(t, resp.String(), "c2VjcmV0")
}

func TestReqPool_ReturnsCleanRequests(t *testing.T) {
	for range 50 {
		r := getReq()
		assert.Equal(t, Req{}, *r, "fields of an earlier request must not leak into the next one")
		*r = Req{ReqIdentifier: 1, Token: "t", SendID: "alice", OperationID: "op", MsgIncr: "1", Data: []byte("x")}
		freeReq(r)
	}
}

func TestGzip_SizesAndPoolInterop(t *testing.T) {
	g := NewGzipCompressor()
	for _, n := range []int{0, 1, 4096, 1 << 20} {
		src := bytes.Repeat([]byte("a"), n)
		plain, err := g.Compress(src)
		require.NoError(t, err)
		pooled, err := g.CompressWithPool(src)
		require.NoError(t, err)

		out, err := g.DecompressWithPool(plain)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(src, out), n)
		out, err = g.DeCompress(pooled)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(src, out), n)
	}
}

func TestGzip_BadInputDoesNotPoisonThePool(t *testing.T) {
	g := NewGzipCompressor()
	good, err := g.CompressWithPool([]byte("hello"))
	require.NoError(t, err)
	for range 20 {
		for name, bad := range map[string][]byte{"empty": nil, "not gzip": []byte("plain"), "truncated": good[:len(good)-6]} {
			_, err := g.DecompressWithPool(bad)
			assert.Error(t, err, name)
			_, err = g.DeCompress(bad)
			assert.Error(t, err, name)
		}
		out, err := g.DecompressWithPool(good)
		require.NoError(t, err)
		assert.Equal(t, "hello", string(out))
	}
}

// KNOWN ISSUE, current behavior. A frame is limited to maxMessageSize bytes on the wire, but the size after
// decompression is not limited, so one small frame makes the gateway allocate up to a thousand times as much.
// Oversized content should be rejected while decompressing.
func TestKnownIssue_DecompressedSizeIsUnlimited(t *testing.T) {
	g := NewGzipCompressor()
	bomb, err := g.Compress(make([]byte, 2<<20))
	require.NoError(t, err)
	require.Less(t, len(bomb), maxMessageSize, "the frame passes the read limit")
	out, err := g.DecompressWithPool(bomb)
	require.NoError(t, err)
	assert.Len(t, out, 2<<20)
}
