package rpccache

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
)

const cacheWait = 10 * time.Second

var errCacheDownstream = errors.New("downstream failed")

// cacheRPC plays all RPC services. handle is keyed by the method name in lower case.
type cacheRPC struct {
	grpc.ClientConnInterface
	mu     sync.Mutex
	handle map[string]func(ctx context.Context, req, resp proto.Message) error
	calls  map[string]int
}

func newCacheRPC() *cacheRPC {
	return &cacheRPC{handle: map[string]func(context.Context, proto.Message, proto.Message) error{}, calls: map[string]int{}}
}

func (r *cacheRPC) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	name := strings.ToLower(method[strings.LastIndex(method, "/")+1:])
	r.mu.Lock()
	r.calls[name]++
	h := r.handle[name]
	r.mu.Unlock()
	if h == nil {
		return fmt.Errorf("unexpected call %s", method)
	}
	return h(ctx, args.(proto.Message), reply.(proto.Message))
}

// answer makes method return resp until it is changed.
func (r *cacheRPC) answer(method string, resp proto.Message, err error) {
	r.on(method, func(_ context.Context, _, out proto.Message) error {
		if resp != nil {
			proto.Merge(out, resp)
		}
		return err
	})
}

func (r *cacheRPC) on(method string, h func(ctx context.Context, req, resp proto.Message) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handle[strings.ToLower(method)] = h
}

func (r *cacheRPC) count(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[strings.ToLower(method)]
}

type quietRedisLog struct{}

func (quietRedisLog) Printf(context.Context, string, ...any) {}

func init() { redis.SetLogger(quietRedisLog{}) }

// pubsubRedis is a Redis that only knows SUBSCRIBE, reached through in-memory connections.
type pubsubRedis struct {
	mu         sync.Mutex
	subs       map[string][]net.Conn
	subscribed chan string
}

func newPubsubRedis(t *testing.T) (*pubsubRedis, redis.UniversalClient) {
	s := &pubsubRedis{subs: map[string][]net.Conn{}, subscribed: make(chan string, 10)}
	c := redis.NewClient(&redis.Options{Dialer: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go s.serve(server)
		return client, nil
	}})
	t.Cleanup(func() { _ = c.Close() })
	return s, c
}

func (s *pubsubRedis) serve(c net.Conn) {
	r := bufio.NewReader(c)
	line := func() (string, error) { l, err := r.ReadString('\n'); return strings.TrimSpace(l), err }
	for {
		l, err := line()
		if err != nil || l == "" || l[0] != '*' {
			return
		}
		n, _ := strconv.Atoi(l[1:])
		args := make([]string, n)
		for i := range args {
			l, err = line()
			if err != nil {
				return
			}
			size, _ := strconv.Atoi(l[1:])
			b := make([]byte, size+2)
			if _, err = io.ReadFull(r, b); err != nil {
				return
			}
			args[i] = string(b[:size])
		}
		s.mu.Lock()
		if strings.EqualFold(args[0], "subscribe") {
			_, _ = fmt.Fprintf(c, "*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(args[1]), args[1])
			s.subs[args[1]] = append(s.subs[args[1]], c)
			select {
			case s.subscribed <- args[1]:
			default: // reconnecting after the test
			}
		} else {
			_, _ = io.WriteString(c, "-ERR unknown command\r\n")
		}
		s.mu.Unlock()
	}
}

func (s *pubsubRedis) publish(channel, payload string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.subs[channel] {
		_, _ = fmt.Fprintf(c, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(channel), channel, len(payload), payload)
	}
}

func (s *pubsubRedis) publishKeys(channel string, keys ...string) {
	b, _ := json.Marshal(keys)
	s.publish(channel, string(b))
}

func (s *pubsubRedis) waitSubscribed(t *testing.T, channel string) {
	t.Helper()
	select {
	case got := <-s.subscribed:
		require.Equal(t, channel, got)
	case <-time.After(cacheWait):
		t.Fatal("no subscription")
	}
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	require.Eventually(t, cond, cacheWait, time.Millisecond, msg)
}

func testLocalCache() *config.LocalCache {
	c := func(topic string) config.CacheConfig {
		return config.CacheConfig{Topic: topic, SlotNum: 2, SlotSize: 100, SuccessExpire: 3600, FailedExpire: 3600}
	}
	return &config.LocalCache{Auth: c("A"), User: c("U"), Group: c("G"), Friend: c("F"), Conversation: c("C")}
}
