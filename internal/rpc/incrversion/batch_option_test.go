package incrversion

import (
	"context"
	"strings"
	"testing"

	"github.com/openimsdk/tools/errs"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

type batchResult struct {
	Versions       map[string]uint
	Delete         map[string][]string
	Insert, Update map[string]string
	Full           map[string]bool
}

type batchQuery struct {
	keys     []string
	versions []uint64
	limits   []int
}

// newBatch syncs key k1 with version 3 of idA.
func newBatch(logs map[string]*model.VersionLog, queries *[]batchQuery) *BatchOption[string, batchResult] {
	return &BatchOption[string, batchResult]{
		Ctx: context.Background(), TargetKeys: []string{"k1"}, VersionIDs: []string{idA.Hex()}, VersionNumbers: []uint64{3},
		Versions: func(_ context.Context, keys []string, versions []uint64, limits []int) (map[string]*model.VersionLog, error) {
			*queries = append(*queries, batchQuery{keys, versions, limits})
			found := map[string]*model.VersionLog{}
			for _, key := range keys {
				found[key] = logs[key]
			}
			return found, nil
		},
		Find: func(_ context.Context, key string, ids []string) (string, error) {
			return key + ":" + strings.Join(ids, ","), nil
		},
		Resp: func(versions map[string]*model.VersionLog, del map[string][]string, insert, update map[string]string, full map[string]bool) *batchResult {
			numbers := map[string]uint{}
			for key, v := range versions {
				numbers[key] = v.Version
			}
			return &batchResult{numbers, del, insert, update, full}
		},
	}
}

func TestBatchOption_WithoutCache(t *testing.T) {
	var queries []batchQuery
	truncated := changes(idA, 5)
	truncated.LogLen = 9
	opt := newBatch(map[string]*model.VersionLog{"changed": changes(idA, 5), "first": changes(idA, 6), "cut": truncated, "replaced": changes(idB, 5), "ahead": changes(idA, 5)}, &queries)
	opt.TargetKeys = []string{"changed", "first", "cut", "replaced", "ahead"}
	opt.VersionIDs = []string{idA.Hex(), "", idA.Hex(), idA.Hex(), idA.Hex()}
	opt.VersionNumbers = []uint64{3, 0, 3, 3, 8}
	got, err := opt.Build()
	require.NoError(t, err)
	require.Equal(t, []batchQuery{{opt.TargetKeys, []uint64{3, 0, 3, 3, 8}, []int{200, 0, 200, 200, 200}}}, queries)
	require.Equal(t, map[string]bool{"changed": false, "first": true, "cut": true, "replaced": true, "ahead": true}, got.Full)
	require.Equal(t, map[string][]string{"changed": {"y"}}, got.Delete)
	require.Equal(t, map[string]string{"changed": "changed:x"}, got.Insert)
	require.Equal(t, map[string]string{"changed": "changed:z"}, got.Update)
	require.EqualValues(t, 6, got.Versions["first"])
}

func TestBatchOption_WithCache(t *testing.T) {
	var queries []batchQuery
	opt := newBatch(map[string]*model.VersionLog{"changed": changes(idA, 5)}, &queries)
	opt.TargetKeys = []string{"changed", "first", "equal"}
	opt.VersionIDs = []string{idA.Hex(), "", idA.Hex()}
	opt.VersionNumbers = []uint64{3, 0, 7}
	opt.CacheMaxVersions = func(_ context.Context, keys []string) (map[string]*model.VersionLog, error) {
		require.Equal(t, []string{"changed", "first", "equal"}, keys)
		return map[string]*model.VersionLog{"changed": {ID: idA, Version: 4}, "first": {ID: idA, Version: 6}, "equal": {ID: idA, Version: 7}}, nil
	}
	got, err := opt.Build()
	require.NoError(t, err)
	require.Equal(t, []batchQuery{{[]string{"changed"}, []uint64{3}, []int{200}}}, queries) // the others need no log
	require.Equal(t, map[string]bool{"changed": false, "first": true, "equal": false}, got.Full)
	require.Equal(t, map[string]uint{"changed": 5, "first": 6, "equal": 7}, got.Versions)
	require.Equal(t, map[string]string{"changed": "changed:x"}, got.Insert)
	require.Empty(t, got.Delete["equal"])
}

func TestBatchOption_MissingSetting(t *testing.T) {
	for name, remove := range map[string]func(o *BatchOption[string, batchResult]){
		"context":  func(o *BatchOption[string, batchResult]) { o.Ctx = nil },
		"keys":     func(o *BatchOption[string, batchResult]) { o.TargetKeys = nil },
		"versions": func(o *BatchOption[string, batchResult]) { o.Versions = nil },
		"find":     func(o *BatchOption[string, batchResult]) { o.Find = nil },
		"resp":     func(o *BatchOption[string, batchResult]) { o.Resp = nil },
	} {
		t.Run(name, func(t *testing.T) {
			opt := newBatch(nil, &[]batchQuery{})
			remove(opt)
			_, err := opt.Build()
			require.True(t, errs.ErrInternalServer.Is(err), "%v", err)
		})
	}
}

func TestBatchOption_ReturnsErrors(t *testing.T) {
	versionsFail := func(context.Context, []string, []uint64, []int) (map[string]*model.VersionLog, error) {
		return nil, errDown
	}
	cache := func(context.Context, []string) (map[string]*model.VersionLog, error) {
		return map[string]*model.VersionLog{"k1": {ID: idA, Version: 5}}, nil
	}
	findFails := func(bad string) func(o *BatchOption[string, batchResult]) {
		return func(o *BatchOption[string, batchResult]) {
			o.Find = func(_ context.Context, _ string, ids []string) (string, error) {
				if ids[0] == bad {
					return "", errDown
				}
				return "", nil
			}
		}
	}
	for name, breakIt := range map[string]func(o *BatchOption[string, batchResult]){
		"cache": func(o *BatchOption[string, batchResult]) {
			o.CacheMaxVersions = func(context.Context, []string) (map[string]*model.VersionLog, error) { return nil, errDown }
		},
		"versions":            func(o *BatchOption[string, batchResult]) { o.Versions = versionsFail },
		"versions with cache": func(o *BatchOption[string, batchResult]) { o.Versions, o.CacheMaxVersions = versionsFail, cache },
		"find inserted":       findFails("x"),
		"find updated":        findFails("z"),
	} {
		t.Run(name, func(t *testing.T) {
			opt := newBatch(map[string]*model.VersionLog{"k1": changes(idA, 5)}, &[]batchQuery{})
			breakIt(opt)
			_, err := opt.Build()
			require.ErrorIs(t, err, errDown)
		})
	}
}

// A client whose version was replaced gets a full sync, even if the number is the same or smaller.
func TestBatchOption_ReplacedVersionNeedsFullSync(t *testing.T) {
	for _, version := range []uint{3, 9} {
		var queries []batchQuery
		opt := newBatch(nil, &queries)
		opt.CacheMaxVersions = func(context.Context, []string) (map[string]*model.VersionLog, error) {
			return map[string]*model.VersionLog{"k1": {ID: idB, Version: version}}, nil
		}
		got, err := opt.Build()
		require.NoError(t, err)
		require.True(t, got.Full["k1"])
		require.Empty(t, queries)
	}
}

func TestBatchOption_MissingVersionLogIsAnError(t *testing.T) {
	none := func(context.Context, []string) (map[string]*model.VersionLog, error) {
		return map[string]*model.VersionLog{}, nil
	}
	newer := func(context.Context, []string) (map[string]*model.VersionLog, error) {
		return map[string]*model.VersionLog{"k1": {ID: idA, Version: 5}}, nil
	}
	for name, cache := range map[string]func(context.Context, []string) (map[string]*model.VersionLog, error){
		"not in the cache": none, "not in the database": newer, "without a cache": nil,
	} {
		t.Run(name, func(t *testing.T) {
			opt := newBatch(nil, &[]batchQuery{})
			opt.CacheMaxVersions = cache
			_, err := opt.Build()
			require.True(t, errs.ErrInternalServer.Is(err), "%v", err)
		})
	}
}

func TestBatchOption_DifferentLengthsAreAnError(t *testing.T) {
	for name, change := range map[string]func(o *BatchOption[string, batchResult]){
		"no numbers":    func(o *BatchOption[string, batchResult]) { o.VersionNumbers = nil },
		"no ids":        func(o *BatchOption[string, batchResult]) { o.VersionIDs = nil },
		"too many keys": func(o *BatchOption[string, batchResult]) { o.TargetKeys = []string{"k1", "k2"} },
	} {
		t.Run(name, func(t *testing.T) {
			opt := newBatch(nil, &[]batchQuery{})
			change(opt)
			_, err := opt.Build()
			require.True(t, errs.ErrInternalServer.Is(err), "%v", err)
		})
	}
}
