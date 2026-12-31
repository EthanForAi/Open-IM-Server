package localcache

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
)

var bgCache = context.Background()

func cacheFetch(v string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) { return v, nil }
}

func cacheGet(t *testing.T, c Cache[string], key, fetched string) string {
	t.Helper()
	v, err := c.Get(bgCache, key, cacheFetch(fetched))
	require.NoError(t, err)
	return v
}

func TestCache_HitDeleteAndDeleteLocal(t *testing.T) {
	for name, opts := range map[string][]Option{
		"default": nil, "one slot": {WithLocalSlotNum(1), WithLazy()}, "expiration": {WithLocalSlotNum(1), WithExpirationEvict()},
		"no links": {WithLinkDisable()},
	} {
		t.Run(name, func(t *testing.T) {
			var deleted []string
			c := New[string](append(opts, WithDeleteKeyBefore(func(_ context.Context, keys ...string) { deleted = append(deleted, keys...) }))...)
			assert.Equal(t, "1", cacheGet(t, c, "a", "1"))
			assert.Equal(t, "1", cacheGet(t, c, "a", "2"), "from the cache")
			c.DelLocal(bgCache, "a")
			assert.Empty(t, deleted)
			assert.Equal(t, "3", cacheGet(t, c, "a", "3"))
			c.Del(bgCache, "a", "b")
			assert.Equal(t, []string{"a", "b"}, deleted, "the shared cache is cleared too")
			assert.Equal(t, "4", cacheGet(t, c, "a", "4"))
			c.Stop()
		})
	}
}

func TestCache_LinkedKeysAreDeletedTogether(t *testing.T) {
	c := New[string](WithLinkSlotNum(4))
	_, err := c.GetLink(bgCache, "isFriend:a:b", cacheFetch("yes"), "friendIDs:a")
	require.NoError(t, err)
	assert.Equal(t, "x", cacheGet(t, c, "isFriend:c:d", "x"))
	c.Del(bgCache, "friendIDs:a")
	assert.Equal(t, "no", cacheGet(t, c, "isFriend:a:b", "no"))
	assert.Equal(t, "x", cacheGet(t, c, "isFriend:c:d", "y"))
}

func TestCache_ErrorsAreReturnedAndExpire(t *testing.T) {
	c := New[string](WithLocalFailedTTL(5*time.Millisecond), WithLocalSuccessTTL(time.Hour))
	failed := errors.New("failed")
	_, err := c.Get(bgCache, "a", func(context.Context) (string, error) { return "", failed })
	assert.ErrorIs(t, err, failed)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, "ok", cacheGet(t, c, "a", "ok"))
}

func TestCache_WithoutSlotsAlwaysLoads(t *testing.T) {
	for _, opt := range []Option{WithLocalSlotNum(0), WithLocalSlotSize(0)} {
		c := New[string](opt)
		assert.Equal(t, "1", cacheGet(t, c, "a", "1"))
		assert.Equal(t, "2", cacheGet(t, c, "a", "2"))
		c.Del(bgCache, "a")
	}
}

func TestCache_InvalidOptions(t *testing.T) {
	assert.Panics(t, func() { WithLocalSuccessTTL(-1) })
	assert.Panics(t, func() { WithLocalFailedTTL(-1) })
	assert.Panics(t, func() { WithTarget(nil) })
	assert.Panics(t, func() { WithDeleteKeyBefore(nil) })
	assert.NotPanics(t, func() { New[string](WithTarget(EmptyTarget{}), WithLocalSuccessTTL(0), WithLocalFailedTTL(0)) })
}

func TestCache_AnyValue(t *testing.T) {
	v, err := AnyValue[int](1, nil)
	assert.NoError(t, err)
	assert.Equal(t, 1, v)
	v, err = AnyValue[int](nil, errors.New("x"))
	assert.Error(t, err)
	assert.Zero(t, v)
}

func TestCache_LocalDisableAlwaysLoads(t *testing.T) {
	c := New[string](WithLocalDisable())
	assert.Equal(t, "1", cacheGet(t, c, "a", "1"))
	assert.Equal(t, "2", cacheGet(t, c, "a", "2"))
}

// The error of a request that was cancelled or ran out of time must not be given to everybody else.
func TestCache_ErrorOfACancelledRequestIsNotKept(t *testing.T) {
	for _, opts := range [][]Option{nil, {WithLocalSlotNum(1), WithExpirationEvict()}} {
		c := New[string](append(opts, WithLocalFailedTTL(time.Hour))...)
		ctx, cancel := context.WithCancel(bgCache)
		_, err := c.Get(ctx, "a", func(ctx context.Context) (string, error) { cancel(); return "", ctx.Err() })
		assert.Equal(t, context.Canceled, err, "the caller sees the original error")
		assert.Equal(t, "ok", cacheGet(t, c, "a", "ok"))
		assert.Equal(t, "ok", cacheGet(t, c, "a", "not loaded again"))
	}
}

func TestCache_WaitingRequestLoadsAfterACancelledOne(t *testing.T) {
	c := New[string](WithLocalFailedTTL(time.Hour))
	ctx, cancel := context.WithCancel(bgCache)
	loading, got := make(chan struct{}), make(chan string)
	go func() {
		<-loading
		go func() { time.Sleep(10 * time.Millisecond); cancel() }()
		v, _ := c.Get(bgCache, "a", func(context.Context) (string, error) { return "ok", nil })
		got <- v
	}()
	_, err := c.Get(ctx, "a", func(ctx context.Context) (string, error) { close(loading); <-ctx.Done(); return "", ctx.Err() })
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, "ok", <-got)
}

func TestCache_StopWithoutLocalCache(t *testing.T) {
	assert.NotPanics(t, New[string](WithLocalSlotNum(0)).Stop)
	assert.NotPanics(t, New[string]().Stop)
}

var cacheTopics = func() *config.LocalCache {
	c := func(topic string) config.CacheConfig {
		return config.CacheConfig{Topic: topic, SlotNum: 1, SlotSize: 1}
	}
	lc := &config.LocalCache{User: c("U"), Group: c("G"), Friend: c("F"), Conversation: c("C")}
	InitLocalCache(lc) // takes effect once per process
	return lc
}()

func TestCache_PublishedKeysAreSortedByTopic(t *testing.T) {
	got := GetPublishKeysByTopic([]string{"U", "G", "F", "C", "unknown"}, []string{
		"USER_INFO:a", "USER_GLOBAL_RECV_MSG_OPT_KEY:a", "GROUP_INFO:g", "GROUP_MEMBER_IDS:g", "GROUP_MEMBER_INFO:g:a",
		"FRIEND_IDS:a", "BLACK_IDS:a", "CONVERSATION:a:c", "CONVERSATION_IDS:a", "CONVERSATION_NOT_RECEIVE_MESSAGE_USER_IDS:c",
		"SOMETHING_ELSE:a",
	})
	assert.Equal(t, map[string][]string{
		"U": {"USER_INFO:a", "USER_GLOBAL_RECV_MSG_OPT_KEY:a"}, "G": {"GROUP_INFO:g", "GROUP_MEMBER_IDS:g", "GROUP_MEMBER_INFO:g:a"},
		"F": {"FRIEND_IDS:a", "BLACK_IDS:a"}, "C": {"CONVERSATION:a:c", "CONVERSATION_IDS:a", "CONVERSATION_NOT_RECEIVE_MESSAGE_USER_IDS:c"},
		"unknown": {},
	}, got)
	assert.Equal(t, map[string][]string{"G": {}}, GetPublishKeysByTopic([]string{"G"}, []string{"USER_INFO:a"}))
	assert.Empty(t, GetPublishKeysByTopic(nil, []string{"USER_INFO:a"}))
}

// KNOWN ISSUE, current behavior. The message service caches the pinned conversations of a user, but this key is
// not in the list of keys whose deletion is published. After pinning or unpinning, the service works with the old
// list until it expires (5 minutes by default). PinnedConversationIDsKey belongs to the conversation topic.
func TestKnownIssue_PinnedConversationChangeIsNotPublished(t *testing.T) {
	assert.Empty(t, GetPublishKeysByTopic([]string{cacheTopics.Conversation.Topic}, []string{"PINNED_CONVERSATION_IDS:alice"})["C"])
}
