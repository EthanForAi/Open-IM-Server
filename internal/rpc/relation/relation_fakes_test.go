package relation

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/versionctx"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/db/pagination"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/log"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq/memamq"
)

// TestMain keeps the logger from writing to a logs folder next to the source code.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "openim-relation-test")
	if err != nil {
		panic(err)
	}
	if err := relLogTo(dir, log.LevelWarn); err != nil {
		panic(err)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func relLogTo(dir string, level int) error {
	return log.InitLoggerFromConfig("test", "test", "", "", level, false, false, dir, 1, 24, "test", false)
}

// The relation tests run the real friendServer and the real database controllers on top of the in-memory storage below.
// The storage follows the MongoDB code: updates of a missing record fail, deletes of a missing record do not, and every
// change to a friend list adds an entry to the owner's version log.

var errRelStorage = errors.New("storage unavailable")

type relStore struct {
	mu       sync.Mutex
	friends  []*model.Friend
	requests []*model.FriendRequest
	blacks   []*model.Black
	versions map[string]*model.VersionLog
	fail     map[string]error // operation -> error to return

	// Values stay cached until the server deletes them, so a missing invalidation shows up as a stale answer.
	friendIDCache map[string][]string
	blackIDCache  map[string][]string
	versionCache  map[string]*model.VersionLog
}

func (s *relStore) err(op string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fail[op]
}

func (s *relStore) friend(owner, friend string) *model.Friend {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.friends {
		if f.OwnerUserID == owner && f.FriendUserID == friend {
			res := *f
			return &res
		}
	}
	return nil
}

func (s *relStore) request(from, to string) *model.FriendRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.requests {
		if r.FromUserID == from && r.ToUserID == to {
			res := *r
			return &res
		}
	}
	return nil
}

func (s *relStore) version(owner string) model.VersionLog {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v := s.versions[owner]; v != nil {
		return *v
	}
	return model.VersionLog{}
}

func (s *relStore) incrLocked(ctx context.Context, owner string, ids []string, state int32) {
	v := s.versions[owner]
	if v == nil {
		v = &model.VersionLog{ID: primitive.NewObjectID(), DID: owner}
		s.versions[owner] = v
	}
	v.Version++
	for _, id := range ids {
		v.Logs = slices.DeleteFunc(v.Logs, func(e model.VersionLogElem) bool { return e.EID == id })
		v.Logs = append(v.Logs, model.VersionLogElem{EID: id, State: state, Version: v.Version})
	}
	doc := *v
	doc.Logs = slices.Clone(v.Logs)
	versionctx.GetVersionLog(ctx).Append(versionctx.Collection{Name: database.FriendVersionName, Doc: &doc})
}

func relPage[T any](all []T, p pagination.Pagination) (int64, []T) {
	start := min(int(p.GetPageNumber()-1)*int(p.GetShowNumber()), len(all))
	end := min(start+int(p.GetShowNumber()), len(all))
	return int64(len(all)), all[start:end]
}

type relFriendDB struct {
	database.Friend
	*relStore
}

func (d relFriendDB) sorted(match func(f *model.Friend) bool) []*model.Friend {
	d.mu.Lock()
	defer d.mu.Unlock()
	var res []*model.Friend
	for _, f := range d.friends {
		if match(f) {
			c := *f
			res = append(res, &c)
		}
	}
	slices.SortStableFunc(res, func(a, b *model.Friend) int { // pinned first, then the order of creation
		if a.IsPinned == b.IsPinned {
			return 0
		} else if a.IsPinned {
			return -1
		}
		return 1
	})
	return res
}

func (d relFriendDB) Create(ctx context.Context, friends []*model.Friend) error {
	if err := d.err("friend.Create"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	owners := map[string][]string{}
	for _, f := range friends {
		c := *f
		if c.CreateTime.IsZero() {
			c.CreateTime = time.Now()
		}
		d.friends = append(d.friends, &c)
		owners[f.OwnerUserID] = append(owners[f.OwnerUserID], f.FriendUserID)
	}
	for owner, ids := range owners {
		d.incrLocked(ctx, owner, ids, model.VersionStateInsert)
	}
	return nil
}

func (d relFriendDB) Delete(ctx context.Context, owner string, ids []string) error {
	if err := d.err("friend.Delete"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.friends = slices.DeleteFunc(d.friends, func(f *model.Friend) bool {
		return f.OwnerUserID == owner && slices.Contains(ids, f.FriendUserID)
	})
	d.incrLocked(ctx, owner, ids, model.VersionStateDelete)
	return nil
}

func (d relFriendDB) update(ctx context.Context, owner string, ids []string, val map[string]any, mustMatch bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	matched := false
	for _, f := range d.friends {
		if f.OwnerUserID != owner || !slices.Contains(ids, f.FriendUserID) {
			continue
		}
		matched = true
		for k, v := range val {
			switch k {
			case "remark":
				f.Remark = v.(string)
			case "ex":
				f.Ex = v.(string)
			case "is_pinned":
				f.IsPinned = v.(bool)
			default:
				panic("unknown friend field " + k)
			}
		}
	}
	if mustMatch && !matched {
		return errs.Wrap(mongo.ErrNoDocuments)
	}
	if _, ok := val["is_pinned"]; ok {
		ids = append([]string{model.VersionSortChangeID}, ids...)
	}
	d.incrLocked(ctx, owner, ids, model.VersionStateUpdate)
	return nil
}

func (d relFriendDB) UpdateRemark(ctx context.Context, owner, friend, remark string) error {
	if err := d.err("friend.Update"); err != nil {
		return err
	}
	return d.update(ctx, owner, []string{friend}, map[string]any{"remark": remark}, true)
}

func (d relFriendDB) UpdateFriends(ctx context.Context, owner string, ids []string, val map[string]any) error {
	if err := d.err("friend.Update"); err != nil {
		return err
	}
	return d.update(ctx, owner, ids, val, false)
}

func (d relFriendDB) FindUserState(_ context.Context, a, b string) ([]*model.Friend, error) {
	return d.sorted(func(f *model.Friend) bool {
		return f.OwnerUserID == a && f.FriendUserID == b || f.OwnerUserID == b && f.FriendUserID == a
	}), d.err("friend.Find")
}

func (d relFriendDB) FindFriends(_ context.Context, owner string, ids []string) ([]*model.Friend, error) {
	if err := d.err("friend.Find"); err != nil {
		return nil, err
	}
	return d.sorted(func(f *model.Friend) bool { return f.OwnerUserID == owner && slices.Contains(ids, f.FriendUserID) }), nil
}

func (d relFriendDB) FindReversalFriends(_ context.Context, friend string, owners []string) ([]*model.Friend, error) {
	return d.sorted(func(f *model.Friend) bool {
		return f.FriendUserID == friend && slices.Contains(owners, f.OwnerUserID)
	}), nil
}

func (d relFriendDB) FindOwnerFriends(_ context.Context, owner string, p pagination.Pagination) (int64, []*model.Friend, error) {
	if err := d.err("friend.Find"); err != nil {
		return 0, nil, err
	}
	total, page := relPage(d.sorted(func(f *model.Friend) bool { return f.OwnerUserID == owner }), p)
	return total, page, nil
}

func (d relFriendDB) FindFriendUserID(_ context.Context, friend string) ([]string, error) {
	if err := d.err("friend.FindFriendUserID"); err != nil {
		return nil, err
	}
	var owners []string
	for _, f := range d.sorted(func(f *model.Friend) bool { return f.FriendUserID == friend }) {
		owners = append(owners, f.OwnerUserID)
	}
	return owners, nil
}

func (d relFriendDB) IncrVersion(ctx context.Context, owner string, ids []string, state int32) error {
	if err := d.err("friend.IncrVersion:" + owner); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.incrLocked(ctx, owner, ids, state)
	return nil
}

func (d relFriendDB) FindIncrVersion(_ context.Context, owner string, version uint, limit int) (*model.VersionLog, error) {
	if err := d.err("friend.FindIncrVersion"); err != nil {
		return nil, err
	}
	res := d.version(owner)
	res.Logs = slices.DeleteFunc(slices.Clone(res.Logs), func(e model.VersionLogElem) bool { return e.Version <= version })
	res.LogLen = len(res.Logs)
	if limit > 0 && res.LogLen > limit {
		res.Logs = nil // too many changes, the client has to sync everything
	}
	return &res, nil
}

type relRequestDB struct {
	database.FriendRequest
	*relStore
}

func (d relRequestDB) Create(_ context.Context, requests []*model.FriendRequest) error {
	if err := d.err("request.Create"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, r := range requests {
		c := *r
		d.requests = append(d.requests, &c)
	}
	return nil
}

func (d relRequestDB) stored(from, to string) (*model.FriendRequest, error) {
	for _, r := range d.requests {
		if r.FromUserID == from && r.ToUserID == to {
			return r, nil
		}
	}
	return nil, errs.Wrap(mongo.ErrNoDocuments)
}

func (d relRequestDB) Take(_ context.Context, from, to string) (*model.FriendRequest, error) {
	if err := d.err("request.Take"); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	r, err := d.stored(from, to)
	if err != nil {
		return nil, err
	}
	c := *r
	return &c, nil
}

func (d relRequestDB) UpdateByMap(_ context.Context, from, to string, args map[string]any) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	r, err := d.stored(from, to)
	if err != nil {
		return err
	}
	for k, v := range args {
		switch k {
		case "handle_result":
			r.HandleResult = int32(v.(int))
		case "handle_msg":
			r.HandleMsg = v.(string)
		case "req_msg":
			r.ReqMsg = v.(string)
		case "ex":
			r.Ex = v.(string)
		case "create_time":
			r.CreateTime = v.(time.Time)
		default:
			panic("unknown friend request field " + k)
		}
	}
	return nil
}

func (d relRequestDB) Update(_ context.Context, req *model.FriendRequest) error {
	if err := d.err("request.Update"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	r, err := d.stored(req.FromUserID, req.ToUserID)
	if err != nil {
		return err
	}
	if req.HandleResult != 0 {
		r.HandleResult = req.HandleResult
	}
	if req.HandlerUserID != "" {
		r.HandlerUserID = req.HandlerUserID
	}
	if req.HandleMsg != "" {
		r.HandleMsg = req.HandleMsg
	}
	if !req.HandleTime.IsZero() {
		r.HandleTime = req.HandleTime
	}
	return nil
}

func (d relRequestDB) find(match func(r *model.FriendRequest) bool) []*model.FriendRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	var res []*model.FriendRequest
	for _, r := range d.requests {
		if match(r) {
			c := *r
			res = append(res, &c)
		}
	}
	slices.SortStableFunc(res, func(a, b *model.FriendRequest) int { return b.CreateTime.Compare(a.CreateTime) })
	return res
}

func (d relRequestDB) FindBothFriendRequests(_ context.Context, a, b string) ([]*model.FriendRequest, error) {
	if err := d.err("request.FindBoth"); err != nil {
		return nil, err
	}
	return d.find(func(r *model.FriendRequest) bool {
		return r.FromUserID == a && r.ToUserID == b || r.FromUserID == b && r.ToUserID == a
	}), nil
}

func (d relRequestDB) FindToUserID(_ context.Context, to string, results []int, p pagination.Pagination) (int64, []*model.FriendRequest, error) {
	if err := d.err("request.Find"); err != nil {
		return 0, nil, err
	}
	total, page := relPage(d.find(func(r *model.FriendRequest) bool {
		return r.ToUserID == to && (len(results) == 0 || slices.Contains(results, int(r.HandleResult)))
	}), p)
	return total, page, nil
}

func (d relRequestDB) FindFromUserID(_ context.Context, from string, results []int, p pagination.Pagination) (int64, []*model.FriendRequest, error) {
	if err := d.err("request.Find"); err != nil {
		return 0, nil, err
	}
	total, page := relPage(d.find(func(r *model.FriendRequest) bool {
		return r.FromUserID == from && (len(results) == 0 || slices.Contains(results, int(r.HandleResult)))
	}), p)
	return total, page, nil
}

func (d relRequestDB) GetUnhandledCount(_ context.Context, to string, ts int64) (int64, error) {
	if err := d.err("request.Find"); err != nil {
		return 0, err
	}
	return int64(len(d.find(func(r *model.FriendRequest) bool {
		return r.ToUserID == to && r.HandleResult == 0 && (ts == 0 || r.CreateTime.After(time.UnixMilli(ts)))
	}))), nil
}

type relBlackDB struct {
	database.Black
	*relStore
}

func (d relBlackDB) Create(_ context.Context, blacks []*model.Black) error {
	if err := d.err("black.Create"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, b := range blacks {
		if slices.ContainsFunc(d.blacks, func(e *model.Black) bool { return e.OwnerUserID == b.OwnerUserID && e.BlockUserID == b.BlockUserID }) {
			return errs.ErrDuplicateKey.Wrap() // unique index on owner and blocked user
		}
		d.blacks = append(d.blacks, b)
	}
	return nil
}

func (d relBlackDB) Delete(_ context.Context, blacks []*model.Black) error {
	if err := d.err("black.Delete"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, b := range blacks {
		d.blacks = slices.DeleteFunc(d.blacks, func(e *model.Black) bool { return e.OwnerUserID == b.OwnerUserID && e.BlockUserID == b.BlockUserID })
	}
	return nil
}

func (d relBlackDB) FindOwnerBlacks(ctx context.Context, owner string, p pagination.Pagination) (int64, []*model.Black, error) {
	all, err := d.FindOwnerBlackInfos(ctx, owner, nil)
	if err != nil {
		return 0, nil, err
	}
	total, page := relPage(all, p)
	return total, page, nil
}

func (d relBlackDB) FindOwnerBlackInfos(_ context.Context, owner string, ids []string) ([]*model.Black, error) {
	if err := d.err("black.Find"); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var res []*model.Black
	for _, b := range d.blacks {
		if b.OwnerUserID == owner && (len(ids) == 0 || slices.Contains(ids, b.BlockUserID)) {
			res = append(res, b)
		}
	}
	return res, nil
}

// relDeleter collects the cached values to drop and drops them in ChainExecDel, like the Redis implementation.
type relDeleter struct {
	cache.BatchDeleter
	s    *relStore
	drop []func()
}

func (c relDeleter) with(fn func(id string), ids []string) relDeleter {
	c.drop = slices.Clone(c.drop)
	for _, id := range ids {
		c.drop = append(c.drop, func() { fn(id) })
	}
	return c
}

func (c relDeleter) ChainExecDel(context.Context) error {
	if err := c.s.err("cache.Del"); err != nil {
		return err
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	for _, fn := range c.drop {
		fn()
	}
	return nil
}

type relFriendCache struct {
	cache.FriendCache
	relDeleter
}

func (c relFriendCache) ChainExecDel(ctx context.Context) error {
	return c.relDeleter.ChainExecDel(ctx)
}
func (c relFriendCache) ExecDelWithKeys(context.Context, []string) error {
	panic("not used")
}
func (c relFriendCache) Clone() cache.BatchDeleter                     { panic("not used") }
func (c relFriendCache) AddKeys(...string)                             { panic("not used") }
func (c relFriendCache) CloneFriendCache() cache.FriendCache           { return c }
func (c relFriendCache) DelFriend(string, string) cache.FriendCache    { return c }
func (c relFriendCache) DelFriends(string, []string) cache.FriendCache { return c }
func (c relFriendCache) DelOwner(string, []string) cache.FriendCache   { return c }
func (c relFriendCache) DelFriendIDs(owners ...string) cache.FriendCache {
	return relFriendCache{relDeleter: c.with(func(id string) { delete(c.s.friendIDCache, id) }, owners)}
}
func (c relFriendCache) DelMaxFriendVersion(owners ...string) cache.FriendCache {
	return relFriendCache{relDeleter: c.with(func(id string) { delete(c.s.versionCache, id) }, owners)}
}

func (c relFriendCache) GetFriendIDs(_ context.Context, owner string) ([]string, error) {
	if err := c.s.err("cache.GetFriendIDs:" + owner); err != nil {
		return nil, err
	}
	friends := relFriendDB{relStore: c.s}.sorted(func(f *model.Friend) bool { return f.OwnerUserID == owner })
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if ids, ok := c.s.friendIDCache[owner]; ok {
		return slices.Clone(ids), nil
	}
	ids := make([]string, 0, len(friends))
	for _, f := range friends {
		ids = append(ids, f.FriendUserID)
	}
	c.s.friendIDCache[owner] = ids
	return slices.Clone(ids), nil
}

func (c relFriendCache) FindMaxFriendVersion(_ context.Context, owner string) (*model.VersionLog, error) {
	if err := c.s.err("cache.FindMaxFriendVersion"); err != nil {
		return nil, err
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if v := c.s.versionCache[owner]; v != nil {
		return v, nil
	}
	res := &model.VersionLog{}
	if v := c.s.versions[owner]; v != nil {
		res = &model.VersionLog{ID: v.ID, DID: v.DID, Version: v.Version}
	}
	c.s.versionCache[owner] = res
	return res, nil
}

type relBlackCache struct {
	cache.BlackCache
	relDeleter
}

func (c relBlackCache) ChainExecDel(ctx context.Context) error          { return c.relDeleter.ChainExecDel(ctx) }
func (c relBlackCache) ExecDelWithKeys(context.Context, []string) error { panic("not used") }
func (c relBlackCache) Clone() cache.BatchDeleter                       { panic("not used") }
func (c relBlackCache) AddKeys(...string)                               { panic("not used") }
func (c relBlackCache) CloneBlackCache() cache.BlackCache               { return c }
func (c relBlackCache) DelBlackIDs(_ context.Context, owner string) cache.BlackCache {
	return relBlackCache{relDeleter: c.with(func(id string) { delete(c.s.blackIDCache, id) }, []string{owner})}
}

func (c relBlackCache) GetBlackIDs(ctx context.Context, owner string) ([]string, error) {
	blacks, err := relBlackDB{relStore: c.s}.FindOwnerBlackInfos(ctx, owner, nil)
	if err != nil {
		return nil, err
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if ids, ok := c.s.blackIDCache[owner]; ok {
		return ids, nil
	}
	var ids []string
	for _, b := range blacks {
		ids = append(ids, b.BlockUserID)
	}
	c.s.blackIDCache[owner] = ids
	return ids, nil
}

type relTx struct{}

func (relTx) Transaction(ctx context.Context, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

// relUserRPC is the user service. It returns every known user once, however often the ID is asked for, as the real one does.
type relUserRPC struct {
	pbuser.UserClient
	ids []string
	err error
}

func (r *relUserRPC) GetDesignateUsers(_ context.Context, in *pbuser.GetDesignateUsersReq, _ ...grpc.CallOption) (*pbuser.GetDesignateUsersResp, error) {
	if r.err != nil {
		return nil, r.err
	}
	resp := &pbuser.GetDesignateUsersResp{}
	for _, id := range r.ids {
		if slices.Contains(in.UserIDs, id) {
			resp.UsersInfo = append(resp.UsersInfo, &sdkws.UserInfo{UserID: id, Nickname: "nick-" + id, FaceURL: "face-" + id, Ex: "ex-" + id})
		}
	}
	return resp, nil
}

type relHook struct {
	Command string
	Body    map[string]any
}

type relFixture struct {
	t             *testing.T
	store         *relStore
	users         *relUserRPC
	srv           *friendServer
	notifications *memamq.MemoryQueue
	hookQueue     *memamq.MemoryQueue
	mu            sync.Mutex
	sent          []*sdkws.MsgData
	hooks         []relHook
	replies       map[string]string // webhook command -> JSON reply
}

func newRelFixture(t *testing.T) *relFixture {
	f := &relFixture{
		t: t,
		store: &relStore{versions: map[string]*model.VersionLog{}, fail: map[string]error{}, friendIDCache: map[string][]string{},
			blackIDCache: map[string][]string{}, versionCache: map[string]*model.VersionLog{}},
		users:         &relUserRPC{ids: []string{"alice", "bob", "carol", "dave", "mallory", "imAdmin"}},
		notifications: memamq.NewMemoryQueue(1, 256),
		hookQueue:     memamq.NewMemoryQueue(1, 256),
		replies:       map[string]string{},
	}
	hookServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		hook := relHook{Command: strings.TrimPrefix(r.URL.Path, "/")}
		_ = json.Unmarshal(body, &hook.Body)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.hooks = append(f.hooks, hook)
		reply, ok := f.replies[hook.Command]
		if !ok {
			reply = "{}"
		}
		_, _ = io.WriteString(w, reply)
	}))
	deleter := relDeleter{s: f.store}
	db := controller.NewFriendDatabase(relFriendDB{relStore: f.store}, relRequestDB{relStore: f.store}, relFriendCache{relDeleter: deleter}, relTx{})
	userClient := &rpcli.UserClient{UserClient: f.users}
	sender := &FriendNotificationSender{NotificationSender: notification.NewNotificationSender(&config.Notification{},
		notification.WithQueue(f.notifications),
		notification.WithLocalSendMsg(func(_ context.Context, req *msg.SendMsgReq) (*msg.SendMsgResp, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.sent = append(f.sent, req.MsgData)
			return &msg.SendMsgResp{}, nil
		}))}
	WithRpcFunc(userClient.GetUsersInfo)(sender)
	WithFriendDB(db)(sender)
	f.srv = &friendServer{
		db:                 db,
		blackDatabase:      controller.NewBlackDatabase(relBlackDB{relStore: f.store}, relBlackCache{relDeleter: deleter}),
		notificationSender: sender,
		config:             &Config{},
		webhookClient:      webhook.NewWebhookClient(hookServer.URL, f.hookQueue),
		queue:              memamq.NewMemoryQueue(1, 64),
		userClient:         userClient,
	}
	t.Cleanup(func() {
		f.drain()
		hookServer.Close()
	})
	return f
}

// drain runs everything that is still queued. Nothing can be sent afterwards.
func (f *relFixture) drain() {
	f.srv.queue.Stop()
	f.notifications.Stop()
	f.hookQueue.Stop()
}

type relNotice struct {
	Type       int32
	From, Recv string
}

// notices stops the queues and returns the notifications in the order they were sent.
func (f *relFixture) notices() []relNotice {
	f.drain()
	var res []relNotice
	for _, m := range f.sent {
		res = append(res, relNotice{Type: m.ContentType, From: m.SendID, Recv: m.RecvID})
	}
	return res
}

// tips decodes the content of the i-th notification the way a client does.
func (f *relFixture) tips(i int, out proto.Message) {
	f.t.Helper()
	f.drain()
	require.Greater(f.t, len(f.sent), i)
	var elem sdkws.NotificationElem
	require.NoError(f.t, json.Unmarshal(f.sent[i].Content, &elem))
	require.NoError(f.t, json.Unmarshal([]byte(elem.Detail), out))
}

// hook returns the bodies posted for a webhook command.
func (f *relFixture) hook(command string) []map[string]any {
	f.drain()
	var res []map[string]any
	for _, h := range f.hooks {
		if h.Command == command {
			res = append(res, h.Body)
		}
	}
	return res
}

func (f *relFixture) failOn(op string) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.fail[op] = errRelStorage
}

// befriend stores friends for owner, one direction only.
func (f *relFixture) befriend(owner string, friends ...string) {
	for _, id := range friends {
		require.NoError(f.t, relFriendDB{relStore: f.store}.Create(context.Background(), []*model.Friend{{
			OwnerUserID: owner, FriendUserID: id, CreateTime: time.UnixMilli(1700000000123), AddSource: 2, OperatorUserID: owner, Remark: "remark-" + id, Ex: "ex",
		}}))
	}
}

func (f *relFixture) mutual(a, b string) {
	f.befriend(a, b)
	f.befriend(b, a)
}

func (f *relFixture) apply(from, to string, result int32, created int64) {
	require.NoError(f.t, relRequestDB{relStore: f.store}.Create(context.Background(), []*model.FriendRequest{{
		FromUserID: from, ToUserID: to, HandleResult: result, ReqMsg: "hi from " + from, CreateTime: time.UnixMilli(created), HandleTime: time.Unix(0, 0),
	}}))
}

func (f *relFixture) block(owner string, ids ...string) {
	for _, id := range ids {
		require.NoError(f.t, relBlackDB{relStore: f.store}.Create(context.Background(), []*model.Black{{
			OwnerUserID: owner, BlockUserID: id, CreateTime: time.UnixMilli(1700000000123), OperatorUserID: owner, Ex: "why",
		}}))
	}
}

const relReject = `{"actionCode":0,"errCode":5001,"errMsg":"denied","errDlt":"by policy","nextCode":1}`

// relAs is a request made by a logged-in user. imAdmin is the only system administrator.
func relAs(userID string) context.Context {
	ctx := authverify.WithIMAdminUserIDs(mcontext.NewCtx("op"), []string{"imAdmin"})
	return versionctx.WithVersionLog(mcontext.WithOpUserIDContext(ctx, userID))
}

func relPaging(page, size int32) *sdkws.RequestPagination {
	return &sdkws.RequestPagination{PageNumber: page, ShowNumber: size}
}

func relCode(t *testing.T, err error) int {
	t.Helper()
	require.Error(t, err)
	var code errs.CodeError
	require.ErrorAs(t, errs.Unwrap(err), &code, "not a coded error: %v", err)
	return code.Code()
}
