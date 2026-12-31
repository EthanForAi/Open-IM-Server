package user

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
	"go.mongodb.org/mongo-driver/mongo"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/internal/rpc/relation"
	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	pbgroup "github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/msg"
	pbrelation "github.com/openimsdk/protocol/relation"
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
	dir, err := os.MkdirTemp("", "openim-user-test")
	if err != nil {
		panic(err)
	}
	if err := usrLogTo(dir, log.LevelWarn); err != nil {
		panic(err)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func usrLogTo(dir string, level int) error {
	return log.InitLoggerFromConfig("test", "test", "", "", level, false, false, dir, 1, 24, "test", false)
}

// The user tests run the real userServer and the real database controllers on top of the in-memory storage below, which follows the
// MongoDB and Redis code.

var errUsrStorage = errors.New("storage unavailable")

type usrCommand struct {
	userID    string
	kind      int32
	uuid      string
	value, ex string
}

type usrStore struct {
	mu       sync.Mutex
	users    []*model.User
	commands []usrCommand
	configs  map[string]map[string]string
	updates  []map[string]any // arguments of every user update
	fail     map[string]error
	cached   map[string]model.User         // stays until the server deletes it
	cfgCache map[string]map[string]string  // same for the client config
	counted  []*time.Time                  // arguments of CountTotal
	ranges   [][2]time.Time                // arguments of CountRangeEverydayTotal
	keyword  [][2]string                   // user ID and nickname of every keyword search
	online   map[string]map[int32]struct{} // user -> platforms
	sorted   map[string]string             // argument of SortQuery
	allTaken bool                          // every ID that is asked for exists
}

func (s *usrStore) err(op string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fail[op]
}

func (s *usrStore) find(match func(u *model.User) bool) []*model.User {
	s.mu.Lock()
	defer s.mu.Unlock()
	var res []*model.User
	for _, u := range s.users {
		if match(u) {
			c := *u
			res = append(res, &c)
		}
	}
	return res
}

func (s *usrStore) user(id string) *model.User {
	if res := s.find(func(u *model.User) bool { return u.UserID == id }); len(res) > 0 {
		return res[0]
	}
	return nil
}

func usrPage[T any](all []T, p pagination.Pagination) (int64, []T) {
	start := min(int(p.GetPageNumber()-1)*int(p.GetShowNumber()), len(all))
	end := min(start+int(p.GetShowNumber()), len(all))
	return int64(len(all)), all[start:end]
}

type usrDB struct {
	database.User
	*usrStore
}

func (d usrDB) Create(_ context.Context, users []*model.User) error {
	if err := d.err("user.Create"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.users = append(d.users, users...)
	return nil
}

func (d usrDB) UpdateByMap(_ context.Context, id string, args map[string]any) error {
	if err := d.err("user.Update"); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(args) == 0 {
		return nil
	}
	d.updates = append(d.updates, args)
	i := slices.IndexFunc(d.users, func(u *model.User) bool { return u.UserID == id })
	if i < 0 {
		return errs.Wrap(mongo.ErrNoDocuments)
	}
	u := d.users[i]
	for k, v := range args {
		switch k { // the bson names of model.User, MongoDB stores any other name without effect
		case "nickname":
			u.Nickname = v.(string)
		case "face_url":
			u.FaceURL = v.(string)
		case "ex":
			u.Ex = v.(string)
		case "app_manger_level":
			u.AppMangerLevel = v.(int32)
		case "global_recv_msg_opt":
			u.GlobalRecvMsgOpt = v.(int32)
		}
	}
	return nil
}

func (d usrDB) Find(_ context.Context, ids []string) ([]*model.User, error) {
	if err := d.err("user.Find"); err != nil {
		return nil, err
	}
	return d.find(func(u *model.User) bool { return slices.Contains(ids, u.UserID) }), nil
}

func (d usrDB) TakeNotification(_ context.Context, level int64) ([]*model.User, error) {
	if err := d.err("user.TakeNotification"); err != nil {
		return nil, err
	}
	return d.find(func(u *model.User) bool { return int64(u.AppMangerLevel) == level }), nil
}

func (d usrDB) TakeGTEAppManagerLevel(_ context.Context, level int64) ([]*model.User, error) {
	if err := d.err("user.TakeGTE"); err != nil {
		return nil, err
	}
	return d.find(func(u *model.User) bool { return int64(u.AppMangerLevel) >= level }), nil
}

func (d usrDB) TakeByNickname(_ context.Context, name string) ([]*model.User, error) {
	if err := d.err("user.TakeByNickname"); err != nil {
		return nil, err
	}
	return d.find(func(u *model.User) bool { return u.Nickname == name }), nil
}

func (d usrDB) PageFindUser(_ context.Context, l1, l2 int64, p pagination.Pagination) (int64, []*model.User, error) {
	if err := d.err("user.Page"); err != nil {
		return 0, nil, err
	}
	total, page := usrPage(d.find(func(u *model.User) bool { return int64(u.AppMangerLevel) == l1 || int64(u.AppMangerLevel) == l2 }), p)
	return total, page, nil
}

func (d usrDB) PageFindUserWithKeyword(_ context.Context, l1, l2 int64, id, name string, p pagination.Pagination) (int64, []*model.User, error) {
	if err := d.err("user.Page"); err != nil {
		return 0, nil, err
	}
	d.keyword = append(d.keyword, [2]string{id, name})
	total, page := usrPage(d.find(func(u *model.User) bool {
		return (int64(u.AppMangerLevel) == l1 || int64(u.AppMangerLevel) == l2) &&
			(id != "" && strings.Contains(u.UserID, id) || name != "" && strings.Contains(u.Nickname, name))
	}), p)
	return total, page, nil
}

func (d usrDB) GetAllUserID(_ context.Context, p pagination.Pagination) (int64, []string, error) {
	if err := d.err("user.Page"); err != nil {
		return 0, nil, err
	}
	total, page := usrPage(d.find(func(*model.User) bool { return true }), p)
	var ids []string
	for _, u := range page {
		ids = append(ids, u.UserID)
	}
	return total, ids, nil
}

func (d usrDB) CountTotal(_ context.Context, before *time.Time) (int64, error) {
	if err := d.err("user.Count"); err != nil {
		return 0, err
	}
	d.counted = append(d.counted, before)
	return int64(len(d.find(func(u *model.User) bool { return before == nil || u.CreateTime.Before(*before) }))), nil
}

func (d usrDB) CountRangeEverydayTotal(_ context.Context, start, end time.Time) (map[string]int64, error) {
	if err := d.err("user.CountRange"); err != nil {
		return nil, err
	}
	d.ranges = append(d.ranges, [2]time.Time{start, end})
	res := map[string]int64{}
	for _, u := range d.find(func(u *model.User) bool { return !u.CreateTime.Before(start) && u.CreateTime.Before(end) }) {
		res[u.CreateTime.UTC().Format("2006-01-02")]++
	}
	return res, nil
}

func (d usrDB) SortQuery(_ context.Context, names map[string]string, asc bool) ([]*model.User, error) {
	if err := d.err("user.Sort"); err != nil {
		return nil, err
	}
	d.sorted = names
	res := d.find(func(u *model.User) bool { _, ok := names[u.UserID]; return ok })
	slices.SortFunc(res, func(a, b *model.User) int {
		if asc {
			return strings.Compare(names[a.UserID], names[b.UserID])
		}
		return strings.Compare(names[b.UserID], names[a.UserID])
	})
	return res, nil
}

func (d usrDB) command(id string, kind int32, uuid string) int {
	return slices.IndexFunc(d.commands, func(c usrCommand) bool { return c.userID == id && c.kind == kind && c.uuid == uuid })
}

func (d usrDB) AddUserCommand(_ context.Context, id string, kind int32, uuid, value, ex string) error {
	if err := d.err("command"); err != nil {
		return err
	}
	d.commands = append(d.commands, usrCommand{id, kind, uuid, value, ex})
	return nil
}

func (d usrDB) DeleteUserCommand(_ context.Context, id string, kind int32, uuid string) error {
	i := d.command(id, kind, uuid)
	if i < 0 {
		return errs.ErrRecordNotFound.Wrap()
	}
	d.commands = slices.Delete(d.commands, i, i+1)
	return nil
}

func (d usrDB) UpdateUserCommand(_ context.Context, id string, kind int32, uuid string, val map[string]any) error {
	if len(val) == 0 {
		return nil
	}
	i := d.command(id, kind, uuid)
	if i < 0 {
		return errs.ErrRecordNotFound.Wrap()
	}
	if v, ok := val["value"]; ok {
		d.commands[i].value = v.(string)
	}
	if v, ok := val["ex"]; ok {
		d.commands[i].ex = v.(string)
	}
	return nil
}

func (d usrDB) GetUserCommand(_ context.Context, id string, kind int32) ([]*pbuser.CommandInfoResp, error) {
	if err := d.err("command"); err != nil {
		return nil, err
	}
	var res []*pbuser.CommandInfoResp
	for _, c := range d.commands {
		if c.userID == id && c.kind == kind {
			res = append(res, &pbuser.CommandInfoResp{Type: c.kind, Uuid: c.uuid, Value: c.value, Ex: c.ex, CreateTime: 100})
		}
	}
	return res, nil
}

func (d usrDB) GetAllUserCommand(_ context.Context, id string) ([]*pbuser.AllCommandInfoResp, error) {
	if err := d.err("command"); err != nil {
		return nil, err
	}
	var res []*pbuser.AllCommandInfoResp
	for _, c := range d.commands {
		if c.userID == id {
			res = append(res, &pbuser.AllCommandInfoResp{Type: c.kind, Uuid: c.uuid, Value: c.value, Ex: c.ex, CreateTime: 100})
		}
	}
	return res, nil
}

type usrCache struct {
	cache.UserCache
	*usrStore
	drop []string
}

func (c usrCache) DelUsersInfo(ids ...string) cache.UserCache {
	c.drop = append(slices.Clone(c.drop), ids...)
	return c
}

// The option is not cached here.
func (c usrCache) DelUsersGlobalRecvMsgOpt(...string) cache.UserCache { return c }

func (c usrCache) ChainExecDel(context.Context) error {
	if err := c.err("cache.Del"); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range c.drop {
		delete(c.cached, id)
	}
	return nil
}

func (c usrCache) GetUserInfo(ctx context.Context, id string) (*model.User, error) {
	res, err := c.GetUsersInfo(ctx, []string{id})
	if err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return nil, errs.Wrap(mongo.ErrNoDocuments)
	}
	return res[0], nil
}

func (c usrCache) GetUsersInfo(_ context.Context, ids []string) ([]*model.User, error) {
	if err := c.err("cache.Get"); err != nil {
		return nil, err
	}
	var res []*model.User
	done := map[string]bool{}
	for _, id := range ids {
		if done[id] {
			continue
		}
		done[id] = true
		if u, ok := c.cached[id]; ok {
			res = append(res, &u)
		} else if u := c.user(id); u != nil {
			c.mu.Lock()
			c.cached[id] = *u
			c.mu.Unlock()
			res = append(res, u)
		} else if c.allTaken {
			res = append(res, &model.User{UserID: id})
		}
	}
	return res, nil
}

type usrConfigDB struct {
	database.ClientConfig
	*usrStore
}

func (d usrConfigDB) Set(_ context.Context, id string, cfg map[string]string) error {
	if err := d.err("config"); err != nil {
		return err
	}
	if d.configs[id] == nil {
		d.configs[id] = map[string]string{}
	}
	for k, v := range cfg {
		d.configs[id][k] = v
	}
	return nil
}

func (d usrConfigDB) Del(_ context.Context, id string, keys []string) error {
	if err := d.err("config"); err != nil {
		return err
	}
	for _, k := range keys {
		delete(d.configs[id], k)
	}
	return nil
}

func (d usrConfigDB) GetPage(_ context.Context, id, key string, p pagination.Pagination) (int64, []*model.ClientConfig, error) {
	if err := d.err("config"); err != nil {
		return 0, nil, err
	}
	var all []*model.ClientConfig
	for k, v := range d.configs[id] {
		if key == "" || k == key {
			all = append(all, &model.ClientConfig{UserID: id, Key: k, Value: v})
		}
	}
	slices.SortFunc(all, func(a, b *model.ClientConfig) int { return strings.Compare(a.Key, b.Key) })
	total, page := usrPage(all, p)
	return total, page, nil
}

type usrConfigCache struct{ *usrStore }

func (c usrConfigCache) DeleteUserCache(_ context.Context, ids []string) error {
	for _, id := range ids {
		delete(c.cfgCache, id)
	}
	return c.err("config.cache")
}

func (c usrConfigCache) GetUserConfig(_ context.Context, id string) (map[string]string, error) {
	if err := c.err("config"); err != nil {
		return nil, err
	}
	if v, ok := c.cfgCache[id]; ok {
		return v, nil
	}
	v := map[string]string{}
	for k, val := range c.configs[id] {
		v[k] = val
	}
	c.cfgCache[id] = v
	return v, nil
}

type usrOnline struct{ *usrStore }

func (o usrOnline) GetOnline(_ context.Context, id string) ([]int32, error) {
	if err := o.err("online:" + id); err != nil {
		return nil, err
	}
	var res []int32
	for p := range o.online[id] {
		res = append(res, p)
	}
	slices.Sort(res)
	return res, nil
}

func (o usrOnline) SetUserOnline(_ context.Context, id string, online, offline []int32) error {
	if err := o.err("online:" + id); err != nil {
		return err
	}
	if o.online[id] == nil {
		o.online[id] = map[int32]struct{}{}
	}
	for _, p := range offline {
		delete(o.online[id], p)
	}
	for _, p := range online {
		o.online[id][p] = struct{}{}
	}
	return nil
}

func (o usrOnline) GetAllOnlineUsers(ctx context.Context, cursor uint64) (map[string][]int32, uint64, error) {
	if err := o.err("online:all"); err != nil {
		return nil, 0, err
	}
	res := map[string][]int32{}
	for id := range o.online {
		res[id], _ = o.GetOnline(ctx, id)
	}
	return res, cursor + 1, nil
}

type usrTx struct{}

func (usrTx) Transaction(ctx context.Context, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

type usrGroupRPC struct {
	pbgroup.GroupClient
	mu   sync.Mutex
	reqs []*pbgroup.NotificationUserInfoUpdateReq
	err  error
}

func (r *usrGroupRPC) NotificationUserInfoUpdate(_ context.Context, in *pbgroup.NotificationUserInfoUpdateReq, _ ...grpc.CallOption) (*pbgroup.NotificationUserInfoUpdateResp, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqs = append(r.reqs, in)
	return &pbgroup.NotificationUserInfoUpdateResp{}, r.err
}

type usrRelationRPC struct {
	pbrelation.FriendClient
	mu   sync.Mutex
	reqs []*pbrelation.NotificationUserInfoUpdateReq
	err  error
}

func (r *usrRelationRPC) NotificationUserInfoUpdate(_ context.Context, in *pbrelation.NotificationUserInfoUpdateReq, _ ...grpc.CallOption) (*pbrelation.NotificationUserInfoUpdateResp, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqs = append(r.reqs, in)
	return &pbrelation.NotificationUserInfoUpdateResp{}, r.err
}

type usrHook struct {
	Command string
	Body    map[string]any
}

type usrFixture struct {
	t             *testing.T
	store         *usrStore
	srv           *userServer
	groups        *usrGroupRPC
	relations     *usrRelationRPC
	notifications *memamq.MemoryQueue
	hookQueue     *memamq.MemoryQueue
	mu            sync.Mutex
	sent          []*sdkws.MsgData
	hooks         []usrHook
	replies       map[string]string // webhook command -> JSON reply
}

// newUsrFixture starts with the ordinary users alice and bob, the notification account notice, the robot robot and the administrator imAdmin.
func newUsrFixture(t *testing.T) *usrFixture {
	day := func(n int) time.Time { return time.Date(2024, 1, n, 12, 0, 0, 0, time.UTC) }
	f := &usrFixture{
		t: t,
		store: &usrStore{
			users: []*model.User{
				{UserID: "alice", Nickname: "Alice", FaceURL: "face-alice", Ex: "ex-alice", AppMangerLevel: constant.AppOrdinaryUsers, CreateTime: day(1)},
				{UserID: "bob", Nickname: "Bob", CreateTime: day(2)},
				{UserID: "notice", Nickname: "Notice", FaceURL: "face-notice", AppMangerLevel: constant.AppNotificationAdmin, CreateTime: day(2)},
				{UserID: "robot", Nickname: "Robot", AppMangerLevel: constant.AppRobotAdmin, CreateTime: day(3)},
				{UserID: "imAdmin", Nickname: "Admin", AppMangerLevel: constant.AppAdmin, CreateTime: day(3)},
			},
			configs: map[string]map[string]string{}, fail: map[string]error{}, cached: map[string]model.User{},
			cfgCache: map[string]map[string]string{}, online: map[string]map[int32]struct{}{},
		},
		groups:        &usrGroupRPC{},
		relations:     &usrRelationRPC{},
		notifications: memamq.NewMemoryQueue(1, 64),
		hookQueue:     memamq.NewMemoryQueue(1, 64),
		replies:       map[string]string{},
	}
	hookServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		hook := usrHook{Command: strings.TrimPrefix(r.URL.Path, "/")}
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
	send := func() *notification.NotificationSender {
		return notification.NewNotificationSender(&config.Notification{}, notification.WithQueue(f.notifications),
			notification.WithLocalSendMsg(func(_ context.Context, req *msg.SendMsgReq) (*msg.SendMsgResp, error) {
				f.mu.Lock()
				defer f.mu.Unlock()
				f.sent = append(f.sent, req.MsgData)
				return &msg.SendMsgResp{}, nil
			}))
	}
	f.srv = &userServer{
		online:                   usrOnline{f.store},
		db:                       controller.NewUserDatabase(usrDB{usrStore: f.store}, usrCache{usrStore: f.store}, usrTx{}),
		friendNotificationSender: &relation.FriendNotificationSender{NotificationSender: send()},
		userNotificationSender:   &UserNotificationSender{NotificationSender: send()},
		config:                   &Config{},
		webhookClient:            webhook.NewWebhookClient(hookServer.URL, f.hookQueue),
		groupClient:              &rpcli.GroupClient{GroupClient: f.groups},
		relationClient:           &rpcli.RelationClient{FriendClient: f.relations},
		clientConfig:             controller.NewClientConfigDatabase(usrConfigDB{usrStore: f.store}, usrConfigCache{f.store}, usrTx{}),
		adminUserIDs:             []string{"imAdmin"},
	}
	t.Cleanup(func() {
		f.drain()
		hookServer.Close()
	})
	return f
}

// drain runs everything that is still queued. Nothing can be sent afterwards.
func (f *usrFixture) drain() {
	f.notifications.Stop()
	f.hookQueue.Stop()
}

type usrNotice struct {
	Type       int32
	From, Recv string
}

// notices stops the queues and returns the notifications in the order they were sent.
func (f *usrFixture) notices() []usrNotice {
	f.drain()
	var res []usrNotice
	for _, m := range f.sent {
		res = append(res, usrNotice{Type: m.ContentType, From: m.SendID, Recv: m.RecvID})
	}
	return res
}

func (f *usrFixture) tips(i int, out proto.Message) {
	f.t.Helper()
	f.drain()
	require.Greater(f.t, len(f.sent), i)
	var elem sdkws.NotificationElem
	require.NoError(f.t, json.Unmarshal(f.sent[i].Content, &elem))
	require.NoError(f.t, json.Unmarshal([]byte(elem.Detail), out))
}

// hook returns the bodies posted for a webhook command.
func (f *usrFixture) hook(command string) []map[string]any {
	f.drain()
	var res []map[string]any
	for _, h := range f.hooks {
		if h.Command == command {
			res = append(res, h.Body)
		}
	}
	return res
}

func (f *usrFixture) failOn(op string) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.fail[op] = errUsrStorage
}

const usrReject = `{"actionCode":0,"errCode":5001,"errMsg":"denied","errDlt":"by policy","nextCode":1}`

// usrAs is a request made by a logged-in user. imAdmin is the only system administrator.
func usrAs(userID string) context.Context {
	ctx := authverify.WithIMAdminUserIDs(mcontext.NewCtx("op"), []string{"imAdmin"})
	return mcontext.WithOpUserIDContext(ctx, userID)
}

func usrPaging(page, size int32) *sdkws.RequestPagination {
	return &sdkws.RequestPagination{PageNumber: page, ShowNumber: size}
}

func usrCode(t *testing.T, err error) int {
	t.Helper()
	require.Error(t, err)
	var code errs.CodeError
	require.ErrorAs(t, errs.Unwrap(err), &code, "not a coded error: %v", err)
	return code.Code()
}
