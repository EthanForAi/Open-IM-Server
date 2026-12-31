package redis

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type batchItem struct{ ID string }

// readBatch reads ids and calls during while the missing ones are loaded. It returns the IDs of the items.
func readBatch(ctx context.Context, rc *rocksCacheClient, ids []string, during func(ids []string) error) ([]string, error) {
	items, err := batchGetCache2(ctx, rc, time.Hour, ids, func(id string) string { return "key:" + id }, func(v *batchItem) string { return v.ID },
		func(_ context.Context, ids []string) ([]*batchItem, error) {
			if during != nil {
				if err := during(ids); err != nil {
					return nil, err
				}
			}
			res := make([]*batchItem, 0, len(ids))
			for _, id := range ids {
				res = append(res, &batchItem{ID: id})
			}
			return res, nil
		})
	res := make([]string, 0, len(items))
	for _, item := range items {
		res = append(res, item.ID)
	}
	slices.Sort(res)
	return res, err
}

// requireReadable fails when a key is still locked. It returns the IDs that had to be loaded again.
func requireReadable(t *testing.T, rc *rocksCacheClient, ids []string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var loaded []string
	got, err := readBatch(ctx, rc, ids, func(ids []string) error { loaded = append(loaded, ids...); return nil })
	require.NoError(t, err, "a key is still locked")
	assert.Equal(t, ids, got)
	return loaded
}

func TestCacheBatchRead_DeletedKeyDoesNotLockTheOthers(t *testing.T) {
	ids := []string{"g1", "g2", "g3"}
	for _, deleted := range ids {
		t.Run(deleted, func(t *testing.T) {
			rc := newRocksCacheClient(newMemRedis())
			got, err := readBatch(context.Background(), rc, ids, func([]string) error {
				return rc.GetClient().TagAsDeletedBatch2(context.Background(), []string{"key:" + deleted})
			})
			require.NoError(t, err)
			assert.Equal(t, ids, got)
			assert.Equal(t, []string{deleted}, requireReadable(t, rc, ids), "only the deleted item is loaded again")
		})
	}
}

func TestCacheBatchRead_FailuresReleaseTheLocks(t *testing.T) {
	ids := []string{"g1", "g2"}
	errLoad := errors.New("load failed")
	t.Run("load fails", func(t *testing.T) {
		rc := newRocksCacheClient(newMemRedis())
		_, err := readBatch(context.Background(), rc, ids, func([]string) error { return errLoad })
		require.ErrorIs(t, err, errLoad)
		assert.Equal(t, ids, requireReadable(t, rc, ids))
	})
	t.Run("caller gives up during the load", func(t *testing.T) {
		rc := newRocksCacheClient(newMemRedis())
		ctx, cancel := context.WithCancel(context.Background())
		_, err := readBatch(ctx, rc, ids, func([]string) error { cancel(); return ctx.Err() })
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, ids, requireReadable(t, rc, ids))
	})
	t.Run("load panics", func(t *testing.T) {
		rc := newRocksCacheClient(newMemRedis())
		func() {
			defer func() { _ = recover() }()
			_, _ = readBatch(context.Background(), rc, ids, func([]string) error { panic("broken") })
		}()
		assert.Equal(t, ids, requireReadable(t, rc, ids))
	})
	t.Run("answer of the lock request is lost", func(t *testing.T) {
		mem := newMemRedis()
		mem.loseAnswer = "lockMissing"
		rc := newRocksCacheClient(mem)
		_, err := readBatch(context.Background(), rc, ids, nil)
		require.ErrorIs(t, err, errCacheTest)
		assert.Equal(t, ids, requireReadable(t, rc, ids))
	})
}

// With one key the lock would stay as well, and everybody else would wait until it expires.
func TestCacheRead_CancelledLoadReleasesTheLock(t *testing.T) {
	rc := newRocksCacheClient(newMemRedis())
	ctx, cancel := context.WithCancel(context.Background())
	_, err := getCache(ctx, rc, "key:g1", time.Hour, func(ctx context.Context) (*batchItem, error) { cancel(); return nil, ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []string{"g1"}, requireReadable(t, rc, []string{"g1"}))
}

// Two readers that each keep a lock and wait for the other one would block each other until the locks expire.
func TestCacheBatchRead_WaitingReaderKeepsNoLock(t *testing.T) {
	mem := newMemRedis()
	rc := newRocksCacheClient(mem)
	loading, finish, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		_, err := readBatch(context.Background(), rc, []string{"g1"}, func([]string) error { close(loading); <-finish; return nil })
		assert.NoError(t, err)
	}()
	<-loading

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	second := make(chan []string, 1)
	go func() {
		got, err := readBatch(ctx, rc, []string{"g1", "g2"}, func(ids []string) error { assert.Equal(t, []string{"g2"}, ids); return nil })
		assert.NoError(t, err)
		second <- got
	}()
	require.Eventually(t, func() bool {
		mem.mu.Lock()
		defer mem.mu.Unlock()
		return mem.hashes["key:g2"]["value"] != ""
	}, 2*time.Second, 5*time.Millisecond)
	assert.Empty(t, requireReadable(t, rc, []string{"g2"}))
	assert.Empty(t, second, "g1 is not loaded yet")

	short, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelShort()
	_, err := readBatch(short, rc, []string{"g1"}, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	close(finish)
	<-done
	assert.Equal(t, []string{"g1", "g2"}, <-second)
}

func TestCacheBatchRead_ConcurrentReadersAndDeletes(t *testing.T) {
	rc := newRocksCacheClient(newMemRedis())
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	ids := []string{"g1", "g2", "g3", "g4"}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for n := range 20 {
				order := slices.Concat(ids[(i+n)%4:], ids[:(i+n)%4])
				got, err := readBatch(ctx, rc, order, nil)
				if !assert.NoError(t, err) {
					return
				}
				assert.Equal(t, ids, got)
				assert.NoError(t, rc.GetClient().TagAsDeletedBatch2(ctx, []string{"key:" + ids[n%4], "key:" + ids[(n+1)%4]}))
			}
		})
	}
	wg.Wait()
	requireReadable(t, rc, ids)
}

func TestCacheBatchRead_UnknownItemsAreRemembered(t *testing.T) {
	rc := newRocksCacheClient(newMemRedis())
	reads := 0
	for range 2 {
		items, err := batchGetCache2(context.Background(), rc, time.Hour, []string{"a", "nobody", "a"}, strings.ToUpper, func(v *batchItem) string { return v.ID },
			func(_ context.Context, ids []string) ([]*batchItem, error) {
				reads++
				assert.Equal(t, []string{"a", "nobody"}, ids)
				return []*batchItem{{ID: "a"}, {ID: "not requested"}}, nil
			})
		require.NoError(t, err)
		assert.Equal(t, []*batchItem{{ID: "a"}}, items)
	}
	assert.Equal(t, 1, reads)
}
