package incrversion

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/openimsdk/tools/errs"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
)

var (
	idA     = primitive.ObjectID{11: 1}
	idB     = primitive.ObjectID{11: 2}
	errDown = errors.New("connection lost")
)

// result is what a caller builds from one incremental sync.
type result struct {
	Version        uint
	Delete         []string
	Insert, Update []string
	Full           bool
}

// changes is a complete log: x was inserted, y deleted and z updated.
func changes(id primitive.ObjectID, version uint) *model.VersionLog {
	return &model.VersionLog{ID: id, Version: version, LogLen: 3, Logs: []model.VersionLogElem{
		{EID: "x", State: model.VersionStateInsert, Version: version},
		{EID: "y", State: model.VersionStateDelete, Version: version},
		{EID: "z", State: model.VersionStateUpdate, Version: version},
	}}
}

type query struct {
	key     string
	version uint
	limit   int
}

func newOption(log *model.VersionLog, queries *[]query) *Option[string, result] {
	return &Option[string, result]{
		Ctx: context.Background(), VersionKey: "key", VersionID: idA.Hex(), VersionNumber: 3,
		Version: func(_ context.Context, key string, version uint, limit int) (*model.VersionLog, error) {
			*queries = append(*queries, query{key, version, limit})
			return log, nil
		},
		Find: func(_ context.Context, ids []string) ([]string, error) {
			return []string{"found " + strings.Join(ids, ",")}, nil
		},
		Resp: func(version *model.VersionLog, del []string, insert, update []string, full bool) *result {
			return &result{version.Version, del, insert, update, full}
		},
	}
}

func TestOption_Build(t *testing.T) {
	incremental := result{Version: 5, Delete: []string{"y"}, Insert: []string{"found x"}, Update: []string{"found z"}}
	full := result{Version: 5, Full: true}
	truncated := changes(idA, 5)
	truncated.LogLen = 4
	for _, tt := range []struct {
		name    string
		id      string
		version uint64
		cache   *model.VersionLog // nil: no cache is used
		log     *model.VersionLog
		want    result
		queries []query // full syncs ask for no changes
	}{
		{"changes", idA.Hex(), 3, nil, changes(idA, 5), incremental, []query{{"key", 3, 200}}},
		{"no version id", "", 3, nil, changes(idA, 5), full, []query{{"key", 0, 0}}},
		{"broken version id", "xyz", 3, nil, changes(idA, 5), full, []query{{"key", 0, 0}}},
		{"zero version id", primitive.NilObjectID.Hex(), 3, nil, changes(idA, 5), full, []query{{"key", 0, 0}}},
		{"version 0", idA.Hex(), 0, nil, changes(idA, 5), full, []query{{"key", 0, 0}}},
		{"version id was replaced", idB.Hex(), 3, nil, changes(idA, 5), full, []query{{"key", 3, 200}}},
		{"client is ahead", idA.Hex(), 6, nil, changes(idA, 5), full, []query{{"key", 6, 200}}},
		{"log was cut", idA.Hex(), 3, nil, truncated, full, []query{{"key", 3, 200}}},
		{"no changes", idA.Hex(), 5, nil, &model.VersionLog{ID: idA, Version: 5}, result{Version: 5}, []query{{"key", 5, 200}}},

		{"cache, changes", idA.Hex(), 3, changes(idA, 5), changes(idA, 5), incremental, []query{{"key", 3, 200}}},
		{"cache, up to date", idA.Hex(), 5, &model.VersionLog{ID: idA, Version: 5}, nil, result{Version: 5}, nil},
		{"cache, first sync", "", 0, &model.VersionLog{ID: idA, Version: 5}, nil, full, nil},
		{"cache, version id was replaced", idB.Hex(), 5, &model.VersionLog{ID: idA, Version: 5}, nil, full, nil},
		{"cache, client is ahead", idA.Hex(), 6, &model.VersionLog{ID: idA, Version: 5}, changes(idA, 5), full, []query{{"key", 6, 200}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var queries []query
			opt := newOption(tt.log, &queries)
			opt.VersionID, opt.VersionNumber = tt.id, tt.version
			if tt.cache != nil {
				opt.CacheMaxVersion = func(_ context.Context, key string) (*model.VersionLog, error) {
					require.Equal(t, "key", key)
					return tt.cache, nil
				}
			}
			got, err := opt.Build()
			require.NoError(t, err)
			require.Equal(t, tt.want.Full, got.Full)
			require.Equal(t, tt.want.Version, got.Version)
			require.ElementsMatch(t, tt.want.Delete, got.Delete)
			require.Equal(t, tt.want.Insert, got.Insert)
			require.Equal(t, tt.want.Update, got.Update)
			require.Equal(t, tt.queries, queries)
		})
	}
}

func TestOption_MissingSetting(t *testing.T) {
	for name, remove := range map[string]func(o *Option[string, result]){
		"context": func(o *Option[string, result]) { o.Ctx = nil },
		"key":     func(o *Option[string, result]) { o.VersionKey = "" },
		"version": func(o *Option[string, result]) { o.Version = nil },
		"find":    func(o *Option[string, result]) { o.Find = nil },
		"resp":    func(o *Option[string, result]) { o.Resp = nil },
	} {
		t.Run(name, func(t *testing.T) {
			opt := newOption(changes(idA, 5), &[]query{})
			remove(opt)
			_, err := opt.Build()
			require.True(t, errs.ErrInternalServer.Is(err), "%v", err)
		})
	}
}

func TestOption_ReturnsErrors(t *testing.T) {
	findFails := func(bad string) func(o *Option[string, result]) {
		return func(o *Option[string, result]) {
			o.Find = func(_ context.Context, ids []string) ([]string, error) {
				if ids[0] == bad {
					return nil, errDown
				}
				return ids, nil
			}
		}
	}
	for name, breakIt := range map[string]func(o *Option[string, result]){
		"cache": func(o *Option[string, result]) {
			o.CacheMaxVersion = func(context.Context, string) (*model.VersionLog, error) { return nil, errDown }
		},
		"version": func(o *Option[string, result]) {
			o.Version = func(context.Context, string, uint, int) (*model.VersionLog, error) { return nil, errDown }
		},
		"find inserted": findFails("x"),
		"find updated":  findFails("z"),
	} {
		t.Run(name, func(t *testing.T) {
			opt := newOption(changes(idA, 5), &[]query{})
			breakIt(opt)
			got, err := opt.Build()
			require.ErrorIs(t, err, errDown)
			require.Nil(t, got)
		})
	}
}
