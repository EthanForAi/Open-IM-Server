package lru

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errLRUFetch = errors.New("fetch failed")

type lruCounts struct{ hit, success, failed, delHit, delMiss atomic.Int64 }

func (c *lruCounts) IncrGetHit()      { c.hit.Add(1) }
func (c *lruCounts) IncrGetSuccess()  { c.success.Add(1) }
func (c *lruCounts) IncrGetFailed()   { c.failed.Add(1) }
func (c *lruCounts) IncrDelHit()      { c.delHit.Add(1) }
func (c *lruCounts) IncrDelNotFound() { c.delMiss.Add(1) }

type lruMaker func(size int, successTTL, failedTTL time.Duration, target Target, onEvict EvictCallback[string, int]) LRU[string, int]

var lruKinds = map[string]lruMaker{
	"lazy": func(size int, s, f time.Duration, t Target, e EvictCallback[string, int]) LRU[string, int] {
		return NewLazyLRU(size, s, f, t, e)
	},
	"expiration": NewExpirationLRU[string, int],
	"slot": func(size int, s, f time.Duration, t Target, e EvictCallback[string, int]) LRU[string, int] {
		return NewSlotLRU(3, func(k string) uint64 { return uint64(len(k)) }, func() LRU[string, int] { return NewLazyLRU(size, s, f, t, e) })
	},
}

func eachLRU(t *testing.T, fn func(t *testing.T, make lruMaker)) {
	for name, m := range lruKinds {
		t.Run(name, func(t *testing.T) { fn(t, m) })
	}
}

func noLRUFetch(t *testing.T) func() (int, error) {
	return func() (int, error) { t.Error("must be answered from the cache"); return 0, nil }
}

func TestLRU_GetSetDel(t *testing.T) {
	eachLRU(t, func(t *testing.T, make lruMaker) {
		c := &lruCounts{}
		x := make(10, time.Hour, time.Hour, c, nil)
		v, err := x.Get("a", func() (int, error) { return 1, nil })
		require.NoError(t, err)
		assert.Equal(t, 1, v)
		v, _ = x.Get("a", noLRUFetch(t))
		assert.Equal(t, 1, v)

		x.Set("a", 2)
		x.Set("bb", 3)
		v, _ = x.Get("a", noLRUFetch(t))
		assert.Equal(t, 2, v)
		assert.True(t, x.SetHas("bb", 4))
		v, _ = x.Get("bb", noLRUFetch(t))
		assert.Equal(t, 4, v)
		assert.False(t, x.SetHas("ccc", 5), "only known keys are updated")
		v, _ = x.Get("ccc", func() (int, error) { return 6, nil })
		assert.Equal(t, 6, v)

		assert.True(t, x.Del("a"))
		assert.False(t, x.Del("a"))
		v, _ = x.Get("a", func() (int, error) { return 7, nil })
		assert.Equal(t, 7, v, "read again after the delete")
		assert.EqualValues(t, 1, c.delHit.Load())
		assert.EqualValues(t, 1, c.delMiss.Load())
		x.Stop()
	})
}

func TestLRU_ExpiresAndEvicts(t *testing.T) {
	eachLRU(t, func(t *testing.T, make lruMaker) {
		x := make(10, 5*time.Millisecond, time.Hour, &lruCounts{}, nil)
		x.Set("a", 1)
		time.Sleep(20 * time.Millisecond)
		v, _ := x.Get("a", func() (int, error) { return 2, nil })
		assert.Equal(t, 2, v)

		var evicted []string
		x = make(2, time.Hour, time.Hour, &lruCounts{}, func(k string, v int) { evicted = append(evicted, fmt.Sprint(k, v)) })
		x.Set("a", 1)
		x.Set("b", 2)
		_, _ = x.Get("a", noLRUFetch(t))
		x.Set("c", 3) // same slot: all keys have length 1
		assert.Equal(t, []string{"b2"}, evicted, "the least recently used one")
	})
}

func TestLRU_LoadsOnceForConcurrentReaders(t *testing.T) {
	eachLRU(t, func(t *testing.T, make lruMaker) {
		x := make(10, time.Hour, time.Hour, &lruCounts{}, nil)
		var loads atomic.Int64
		var wg sync.WaitGroup
		start := new(sync.WaitGroup)
		start.Add(1)
		for range 20 {
			wg.Go(func() {
				start.Wait()
				v, err := x.Get("a", func() (int, error) { loads.Add(1); time.Sleep(5 * time.Millisecond); return 1, nil })
				assert.NoError(t, err)
				assert.Equal(t, 1, v)
			})
		}
		start.Done()
		wg.Wait()
		assert.EqualValues(t, 1, loads.Load())
	})
}

func TestLRU_DeleteDuringLoadIsNotLost(t *testing.T) {
	eachLRU(t, func(t *testing.T, make lruMaker) {
		x := make(10, time.Hour, time.Hour, &lruCounts{}, nil)
		v, _ := x.Get("a", func() (int, error) { x.Del("a"); return 1, nil })
		assert.Equal(t, 1, v)
		v, _ = x.Get("a", func() (int, error) { return 2, nil })
		assert.Equal(t, 2, v, "the value read before the delete must not stay")
	})
}

func TestLRU_Batch(t *testing.T) {
	eachLRU(t, func(t *testing.T, make lruMaker) {
		x := make(10, time.Hour, time.Hour, &lruCounts{}, nil)
		x.Set("a", 1)
		var asked []string
		got, err := x.GetBatch([]string{"a", "bb", "ccc"}, func(keys []string) (map[string]int, error) {
			asked = append(asked, keys...)
			return map[string]int{keys[0]: len(keys[0])}, nil
		})
		require.NoError(t, err)
		assert.NotContains(t, asked, "a")
		assert.Contains(t, asked, "bb")
		assert.Equal(t, 1, got["a"])
		assert.Equal(t, 2, got["bb"])
		v, _ := x.Get("bb", noLRUFetch(t))
		assert.Equal(t, 2, v)

		got, err = x.GetBatch(nil, func([]string) (map[string]int, error) { t.Error("nothing to load"); return nil, nil })
		assert.NoError(t, err)
		assert.Empty(t, got)
		_, err = x.GetBatch([]string{"dddd"}, func([]string) (map[string]int, error) { return nil, errLRUFetch })
		assert.ErrorIs(t, err, errLRUFetch)
		got, err = x.GetBatch([]string{"dddd"}, func([]string) (map[string]int, error) { return map[string]int{"dddd": 4}, nil })
		assert.NoError(t, err, "a failed load is tried again")
		assert.Equal(t, 4, got["dddd"])
	})
}

func TestLazyLRU_FailureIsRememberedForItsOwnTime(t *testing.T) {
	c := &lruCounts{}
	x := NewLazyLRU[string, int](10, time.Hour, 5*time.Millisecond, c, nil)
	fail := func() (int, error) { return 0, errLRUFetch }
	_, err := x.Get("a", fail)
	assert.ErrorIs(t, err, errLRUFetch)
	time.Sleep(20 * time.Millisecond)
	v, err := x.Get("a", func() (int, error) { return 1, nil })
	assert.NoError(t, err)
	assert.Equal(t, 1, v)

	x = NewLazyLRU[string, int](10, time.Hour, time.Hour, c, nil)
	_, _ = x.Get("a", fail)
	_, err = x.Get("a", noLRUFetch(t))
	assert.ErrorIs(t, err, errLRUFetch)
	_, err = x.GetBatch([]string{"a"}, nil)
	assert.ErrorIs(t, err, errLRUFetch, "also in a batch")
	assert.EqualValues(t, 2, c.failed.Load())
}

func TestLazyLRU_BatchKeepsPartialResultOfAFailureShortly(t *testing.T) {
	x := NewLazyLRU[string, int](10, time.Hour, 5*time.Millisecond, &lruCounts{}, nil)
	got, err := x.GetBatch([]string{"a", "b"}, func([]string) (map[string]int, error) { return map[string]int{"a": 1}, errLRUFetch })
	assert.ErrorIs(t, err, errLRUFetch)
	assert.Equal(t, map[string]int{"a": 1}, got)
	time.Sleep(20 * time.Millisecond)
	v, _ := x.Get("a", func() (int, error) { return 2, nil })
	assert.Equal(t, 2, v)
}

func TestExpirationLRU_FailureIsNotRemembered(t *testing.T) {
	x := NewExpirationLRU[string, int](10, time.Hour, time.Hour, &lruCounts{}, nil)
	_, err := x.Get("a", func() (int, error) { return 0, errLRUFetch })
	assert.ErrorIs(t, err, errLRUFetch)
	v, err := x.Get("a", func() (int, error) { return 1, nil })
	assert.NoError(t, err)
	assert.Equal(t, 1, v)
}

func TestLRU_BatchLoadKeepsANewerValue(t *testing.T) {
	eachLRU(t, func(t *testing.T, make lruMaker) {
		x := make(10, time.Hour, time.Hour, &lruCounts{}, nil)
		_, err := x.GetBatch([]string{"a"}, func([]string) (map[string]int, error) {
			x.Set("a", 2) // the change notice arrives while the old value is on its way
			return map[string]int{"a": 1}, nil
		})
		require.NoError(t, err)
		v, _ := x.Get("a", noLRUFetch(t))
		assert.Equal(t, 2, v)
	})
}

func TestLazyLRU_ChangesDuringABatchLoad(t *testing.T) {
	for name, tc := range map[string]struct {
		expired bool // the key is known, but has to be loaded again
		change  func(x *LazyLRU[string, int])
		want    int
	}{
		"not changed":           {false, func(*LazyLRU[string, int]) {}, 1},
		"changed if known":      {false, func(x *LazyLRU[string, int]) { assert.True(t, x.SetHas("a", 2)) }, 2},
		"loaded by someone":     {false, func(x *LazyLRU[string, int]) { _, _ = x.Get("a", func() (int, error) { return 2, nil }) }, 2},
		"deleted":               {false, func(x *LazyLRU[string, int]) { x.Del("a") }, 3},
		"expired, not changed":  {true, func(*LazyLRU[string, int]) {}, 1},
		"expired, then changed": {true, func(x *LazyLRU[string, int]) { x.SetHas("a", 2) }, 2},
		"expired, then deleted": {true, func(x *LazyLRU[string, int]) { x.Del("a") }, 3},
	} {
		t.Run(name, func(t *testing.T) {
			x := NewLazyLRU[string, int](10, time.Hour, time.Millisecond, &lruCounts{}, nil)
			if tc.expired {
				_, _ = x.Get("a", func() (int, error) { return 0, errLRUFetch })
				time.Sleep(5 * time.Millisecond)
			}
			got, err := x.GetBatch([]string{"a"}, func([]string) (map[string]int, error) {
				tc.change(x)
				return map[string]int{"a": 1}, nil
			})
			require.NoError(t, err)
			assert.Equal(t, 1, got["a"])
			v, err := x.Get("a", func() (int, error) { return 3, nil })
			require.NoError(t, err)
			assert.Equal(t, tc.want, v)
		})
	}
}

func TestLRU_InvalidSize(t *testing.T) {
	assert.Panics(t, func() { NewLazyLRU[string, int](0, 0, 0, &lruCounts{}, nil) })
}

// Removing a key calls the eviction callback while Get may still be storing the loaded value. Run with -race.
func TestLazyLRU_RemoveDuringLoadIsSafe(t *testing.T) {
	x := NewLazyLRU[string, int](10, time.Hour, time.Hour, &lruCounts{}, func(string, int) {})
	for range 1000 {
		loading, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			v, err := x.Get("a", func() (int, error) { close(loading); return 1, nil })
			assert.NoError(t, err)
			assert.Equal(t, 1, v)
		}()
		<-loading
		x.Del("a")
		<-done
		x.Del("a")
	}
}
