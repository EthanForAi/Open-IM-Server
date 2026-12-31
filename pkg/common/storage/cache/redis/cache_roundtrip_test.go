package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache/cachekey"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/localcache"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/s3"
	"github.com/openimsdk/tools/s3/minio"
)

var errCacheTest = errors.New("not available")

// memRedis is an in-memory Redis with just the commands rockscache needs. Its Lua scripts are
// recognized by their text and done in Go. Everything else panics, so no test reaches a server.
type memRedis struct {
	redis.UniversalClient
	mu        sync.Mutex
	hashes    map[string]map[string]string
	published []string
	failEval  bool
	// loseAnswer makes the next script with this text take effect, but answer with an error.
	loseAnswer string
}

func newMemRedis() *memRedis { return &memRedis{hashes: map[string]map[string]string{}} }

func (r *memRedis) hash(key string) map[string]string {
	if r.hashes[key] == nil {
		r.hashes[key] = map[string]string{}
	}
	return r.hashes[key]
}

// lock returns the cached value and "LOCKED" when the caller has to read the database. For a key that somebody else
// has locked it returns the end of that lock instead.
func (r *memRedis) lock(key, now, until, owner string) []any {
	h := r.hash(key)
	var value, lockUntil any
	if v, ok := h["value"]; ok {
		value = v
	}
	if v, ok := h["lockUntil"]; ok {
		lockUntil = v
	}
	if seconds(h["lockUntil"]) < seconds(now) && lockUntil != nil || lockUntil == nil && value == nil {
		h["lockUntil"], h["lockOwner"] = until, owner
		return []any{value, "LOCKED"}
	}
	return []any{value, lockUntil}
}

func seconds(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

// store does nothing when the key was deleted or locked by somebody else in the meantime.
func (r *memRedis) store(key, value, owner string) {
	h := r.hash(key)
	if h["lockOwner"] != owner {
		return
	}
	h["value"] = value
	delete(h, "lockUntil")
	delete(h, "lockOwner")
}

func (r *memRedis) unlock(key, owner string) {
	if h := r.hash(key); h["lockOwner"] == owner {
		h["lockUntil"] = "0"
		delete(h, "lockOwner")
	}
}

func (r *memRedis) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	cmd := redis.NewCmd(ctx)
	if err := ctx.Err(); err != nil {
		cmd.SetErr(err)
		return cmd
	}
	if r.failEval {
		cmd.SetErr(errCacheTest)
		return cmd
	}
	argv := make([]string, 0, len(args))
	for _, arg := range args {
		if list, ok := arg.([]any); ok { // rockscache passes one list
			for _, arg := range list {
				argv = append(argv, fmt.Sprint(arg))
			}
			continue
		}
		argv = append(argv, fmt.Sprint(arg))
	}
	switch {
	case strings.Contains(script, "lockMissing"):
		res := []any{}
		for _, key := range keys {
			item := r.lock(key, argv[0], argv[1], argv[2])
			switch {
			case item[1] == "LOCKED":
				res = append(res, []any{"locked", ""})
			case item[1] != nil:
				res = append(res, []any{"busy", ""})
			default:
				res = append(res, []any{"found", item[0]})
			}
		}
		cmd.SetVal(res)
	case strings.Contains(script, "storeLocked"):
		for i, key := range keys {
			r.store(key, argv[i+1], argv[0])
		}
	case strings.Contains(script, "luaGet"):
		cmd.SetVal(r.lock(keys[0], argv[0], argv[1], argv[2]))
	case strings.Contains(script, "luaSet"):
		r.store(keys[0], argv[0], argv[1])
	case strings.Contains(script, "luaUnlock"), strings.Contains(script, "unlockBatch"):
		for _, key := range keys {
			r.unlock(key, argv[0])
		}
	case strings.Contains(script, "delete"), strings.Contains(script, "luaDeleteBatch"):
		for _, key := range keys {
			r.hash(key)["lockUntil"] = "0"
			delete(r.hash(key), "lockOwner")
		}
	default:
		panic("unknown script: " + script)
	}
	if r.loseAnswer != "" && strings.Contains(script, r.loseAnswer) {
		r.loseAnswer = ""
		cmd.SetErr(errCacheTest)
	}
	return cmd
}

// EvalSha knows no script, so that the callers send the text.
func (r *memRedis) EvalSha(ctx context.Context, _ string, _ []string, _ ...any) *redis.Cmd {
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(noScriptError{})
	return cmd
}

type noScriptError struct{}

func (noScriptError) Error() string { return "NOSCRIPT No matching script" }
func (noScriptError) RedisError()   {}

func (r *memRedis) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, key := range keys {
		delete(r.hashes, key)
	}
	return redis.NewIntResult(int64(len(keys)), nil)
}

func (r *memRedis) HSet(_ context.Context, key string, values ...any) *redis.IntCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hash(key)[values[0].(string)] = fmt.Sprint(values[1])
	return redis.NewIntResult(1, nil)
}

func (r *memRedis) Expire(context.Context, string, time.Duration) *redis.BoolCmd {
	return redis.NewBoolResult(true, nil)
}

func (r *memRedis) Set(ctx context.Context, key string, value any, _ time.Duration) *redis.StatusCmd {
	r.HSet(ctx, key, "plain", value)
	return redis.NewStatusResult("OK", nil)
}

func (r *memRedis) Publish(_ context.Context, channel string, message any) *redis.IntCmd {
	r.published = append(r.published, channel+" "+message.(string))
	return redis.NewIntResult(1, nil)
}

// sourceDB is the database behind all caches. Every answer contains the number of the read, so a
// repeated number means that the answer came from the cache.
type sourceDB struct {
	reads int
	err   error
}

func (d *sourceDB) next() (int, error) {
	d.reads++
	return d.reads, d.err
}

func (d *sourceDB) ids() ([]string, error) {
	n, err := d.next()
	return []string{fmt.Sprint("id", n)}, err
}

func (d *sourceDB) version(did string) (*model.VersionLog, error) {
	n, err := d.next()
	return &model.VersionLog{DID: did, Version: uint(n)}, err
}

type sourceUser struct {
	database.User
	*sourceDB
}

func (d sourceUser) Take(_ context.Context, userID string) (*model.User, error) {
	n, err := d.next()
	return &model.User{UserID: userID, Nickname: fmt.Sprint(n)}, err
}
func (d sourceUser) Find(_ context.Context, userIDs []string) ([]*model.User, error) {
	n, err := d.next()
	var res []*model.User
	for _, id := range userIDs {
		if id != "nobody" {
			res = append(res, &model.User{UserID: id, Nickname: fmt.Sprint(n)})
		}
	}
	return res, err
}
func (d sourceUser) GetUserGlobalRecvMsgOpt(context.Context, string) (int, error) { return d.next() }

type sourceFriend struct {
	database.Friend
	*sourceDB
}

func (d sourceFriend) FindFriendUserIDs(context.Context, string) ([]string, error) {
	return d.ids()
}
func (d sourceFriend) Take(_ context.Context, owner, friend string) (*model.Friend, error) {
	n, err := d.next()
	return &model.Friend{OwnerUserID: owner, FriendUserID: friend, Remark: fmt.Sprint(n)}, err
}
func (d sourceFriend) FindIncrVersion(_ context.Context, owner string, _ uint, _ int) (*model.VersionLog, error) {
	return d.version(owner)
}

type sourceBlack struct {
	database.Black
	*sourceDB
}

func (d sourceBlack) FindBlackUserIDs(context.Context, string) ([]string, error) { return d.ids() }

type sourceConversation struct {
	database.Conversation
	*sourceDB
}

func (d sourceConversation) FindUserIDAllConversationID(context.Context, string) ([]string, error) {
	return d.ids()
}
func (d sourceConversation) FindUserIDAllNotNotifyConversationID(context.Context, string) ([]string, error) {
	return d.ids()
}
func (d sourceConversation) FindUserIDAllPinnedConversationID(context.Context, string) ([]string, error) {
	return d.ids()
}
func (d sourceConversation) GetConversationNotReceiveMessageUserIDs(context.Context, string) ([]string, error) {
	return d.ids()
}
func (d sourceConversation) GetUserRecvMsgOpt(context.Context, string, string) (int, error) {
	return d.next()
}
func (d sourceConversation) Take(_ context.Context, owner, id string) (*model.Conversation, error) {
	n, err := d.next()
	return &model.Conversation{OwnerUserID: owner, ConversationID: id, Ex: fmt.Sprint(n)}, err
}
func (d sourceConversation) Find(_ context.Context, owner string, ids []string) ([]*model.Conversation, error) {
	n, err := d.next()
	var res []*model.Conversation
	for _, id := range ids {
		res = append(res, &model.Conversation{OwnerUserID: owner, ConversationID: id, Ex: fmt.Sprint(n)})
	}
	return res, err
}
func (d sourceConversation) FindConversationUserVersion(_ context.Context, owner string, _ uint, _ int) (*model.VersionLog, error) {
	return d.version(owner)
}

type sourceGroup struct {
	database.Group
	*sourceDB
}

func (d sourceGroup) Take(_ context.Context, id string) (*model.Group, error) {
	n, err := d.next()
	return &model.Group{GroupID: id, GroupName: fmt.Sprint(n)}, err
}
func (d sourceGroup) Find(_ context.Context, ids []string) ([]*model.Group, error) {
	n, err := d.next()
	var res []*model.Group
	for _, id := range ids {
		res = append(res, &model.Group{GroupID: id, GroupName: fmt.Sprint(n)})
	}
	return res, err
}
func (d sourceGroup) FindJoinSortGroupID(_ context.Context, ids []string) ([]string, error) {
	return append([]string{"sorted"}, ids...), nil
}

// sourceMember has one owner "boss" and one member "bob" in every group.
type sourceMember struct {
	database.GroupMember
	*sourceDB
}

func (d sourceMember) FindMemberUserID(context.Context, string) ([]string, error) { return d.ids() }
func (d sourceMember) FindUserJoinedGroupID(context.Context, string) ([]string, error) {
	return d.ids()
}
func (d sourceMember) FindRoleLevelUserIDs(_ context.Context, id string, level int32) ([]string, error) {
	if id == "empty" {
		return nil, d.err
	}
	if _, err := d.next(); err != nil {
		return nil, err
	}
	return []string{map[int32]string{constant.GroupOwner: "boss", constant.GroupOrdinaryUsers: "bob"}[level]}, nil
}
func (d sourceMember) Take(_ context.Context, id, user string) (*model.GroupMember, error) {
	n, err := d.next()
	return &model.GroupMember{GroupID: id, UserID: user, Nickname: fmt.Sprint(n)}, err
}
func (d sourceMember) Find(_ context.Context, id string, users []string) ([]*model.GroupMember, error) {
	n, err := d.next()
	var res []*model.GroupMember
	for _, user := range users {
		res = append(res, &model.GroupMember{GroupID: id, UserID: user, Nickname: fmt.Sprint(n)})
	}
	return res, err
}
func (d sourceMember) FindInGroup(_ context.Context, user string, ids []string) ([]*model.GroupMember, error) {
	n, err := d.next()
	var res []*model.GroupMember
	for _, id := range ids {
		res = append(res, &model.GroupMember{GroupID: id, UserID: user, Nickname: fmt.Sprint(n)})
	}
	return res, err
}
func (d sourceMember) TakeGroupMemberNum(context.Context, string) (int64, error) {
	n, err := d.next()
	return int64(n), err
}
func (d sourceMember) FindMemberIncrVersion(_ context.Context, id string, _ uint, _ int) (*model.VersionLog, error) {
	return d.version(id)
}
func (d sourceMember) FindJoinIncrVersion(_ context.Context, id string, _ uint, _ int) (*model.VersionLog, error) {
	return d.version(id)
}
func (d sourceMember) BatchFindMemberIncrVersion(_ context.Context, ids []string, _ []uint, _ []int) ([]*model.VersionLog, error) {
	var res []*model.VersionLog
	for _, id := range ids {
		v, _ := d.version(id)
		res = append(res, v)
	}
	return res, d.err
}

type sourceHash struct{ *sourceDB }

func (d sourceHash) GetGroupHash(context.Context, string) (uint64, error) {
	n, err := d.next()
	return uint64(n), err
}

type sourceOther struct {
	database.SeqUser
	database.SeqConversation
	database.ClientConfig
	database.ObjectInfo
	s3.Interface
	database.Msg
	*sourceDB
	set []string
}

func (d *sourceOther) seq() (int64, error) {
	n, err := d.next()
	return int64(n), err
}
func (d *sourceOther) write(args ...any) error {
	d.set = append(d.set, strings.TrimSpace(fmt.Sprintln(args...)))
	return d.err
}
func (d *sourceOther) GetUserMaxSeq(context.Context, string, string) (int64, error)  { return d.seq() }
func (d *sourceOther) GetUserMinSeq(context.Context, string, string) (int64, error)  { return d.seq() }
func (d *sourceOther) GetUserReadSeq(context.Context, string, string) (int64, error) { return d.seq() }
func (d *sourceOther) GetUserReadSeqs(_ context.Context, _ string, ids []string) (map[string]int64, error) {
	n, err := d.next()
	res := map[string]int64{}
	for _, id := range ids {
		if id != "never-read" {
			res[id] = int64(n)
		}
	}
	return res, err
}
func (d *sourceOther) SetUserMaxSeq(_ context.Context, id, user string, seq int64) error {
	return d.write("max", id, user, seq)
}
func (d *sourceOther) SetUserMinSeq(_ context.Context, id, user string, seq int64) error {
	return d.write("min", id, user, seq)
}
func (d *sourceOther) SetUserReadSeq(_ context.Context, id, user string, seq int64) error {
	return d.write("read", id, user, seq)
}
func (d *sourceOther) GetMinSeq(context.Context, string) (int64, error) { return d.seq() }
func (d *sourceOther) SetMinSeq(_ context.Context, id string, seq int64) error {
	return d.write("conversation min", id, seq)
}
func (d *sourceOther) Get(_ context.Context, userID string) (map[string]string, error) {
	n, err := d.next()
	if userID == "" {
		return map[string]string{"shared": "default", "color": "default"}, err
	}
	return map[string]string{"color": userID, "read": fmt.Sprint(n)}, err
}
func (d *sourceOther) Take(_ context.Context, engine, name string) (*model.Object, error) {
	n, err := d.next()
	return &model.Object{Engine: engine, Name: name, Size: int64(n)}, err
}
func (d *sourceOther) StatObject(_ context.Context, name string) (*s3.ObjectInfo, error) {
	n, err := d.next()
	return &s3.ObjectInfo{Key: name, Size: int64(n)}, err
}
func (d *sourceOther) FindSeqs(_ context.Context, _ string, seqs []int64) ([]*model.MsgInfoModel, error) {
	n, err := d.next()
	var res []*model.MsgInfoModel
	for _, seq := range seqs {
		if seq < 100 {
			res = append(res, &model.MsgInfoModel{Msg: &model.MsgDataModel{Seq: seq, Content: fmt.Sprint(n)}})
		}
	}
	return res, err
}

type cacheSet struct {
	rdb          *memRedis
	db           *sourceDB
	other        *sourceOther
	user         cache.UserCache
	friend       cache.FriendCache
	black        cache.BlackCache
	conversation cache.ConversationCache
	group        cache.GroupCache
	seqUser      cache.SeqUser
	seq          cache.SeqConversationCache
	config       cache.ClientConfigCache
	object       cache.ObjectCache
	msg          cache.MsgCache
	image        minio.Cache
}

var cacheTopics = &config.LocalCache{
	User: config.CacheConfig{Topic: "user", SlotNum: 1, SlotSize: 1}, Group: config.CacheConfig{Topic: "group", SlotNum: 1, SlotSize: 1},
	Friend: config.CacheConfig{Topic: "friend", SlotNum: 1, SlotSize: 1}, Conversation: config.CacheConfig{Topic: "conversation", SlotNum: 1, SlotSize: 1},
}

// newCacheSet builds every cache on the same Redis. Without rdb the caches are switched off.
func newCacheSet(mem *memRedis) *cacheSet {
	var rdb redis.UniversalClient
	if mem != nil {
		rdb = mem
	}
	db := &sourceDB{}
	other := &sourceOther{sourceDB: db}
	return &cacheSet{
		rdb: mem, db: db, other: other,
		user:         NewUserCacheRedis(rdb, cacheTopics, sourceUser{sourceDB: db}, nil),
		friend:       NewFriendCacheRedis(rdb, cacheTopics, sourceFriend{sourceDB: db}),
		black:        NewBlackCacheRedis(rdb, cacheTopics, sourceBlack{sourceDB: db}),
		conversation: NewConversationRedis(rdb, cacheTopics, sourceConversation{sourceDB: db}),
		group:        NewGroupCacheRedis(rdb, cacheTopics, sourceGroup{sourceDB: db}, sourceMember{sourceDB: db}, nil, sourceHash{db}),
		seqUser:      NewSeqUserCacheRedis(rdb, other),
		seq:          NewSeqConversationCacheRedis(rdb, other),
		config:       NewClientConfigCache(rdb, other),
		object:       NewObjectCacheRedis(rdb, other),
		msg:          NewMsgCache(rdb, other),
		image:        NewMinioCache(rdb),
	}
}

func answer[T any](v T, err error) (any, error) { return v, err }

type cachedRead struct {
	name string
	read func(*cacheSet) (any, error)
	drop func(*cacheSet) error
}

var cacheCtx = context.Background()

func cachedReads() []cachedRead {
	exec := func(d interface{ ChainExecDel(context.Context) error }) error { return d.ChainExecDel(cacheCtx) }
	return []cachedRead{
		{"user", func(s *cacheSet) (any, error) { return answer(s.user.GetUserInfo(cacheCtx, "alice")) },
			func(s *cacheSet) error { return exec(s.user.DelUsersInfo("alice")) }},
		{"users", func(s *cacheSet) (any, error) { return answer(s.user.GetUsersInfo(cacheCtx, []string{"alice"})) },
			func(s *cacheSet) error { return exec(s.user.DelUsersInfo("x", "alice")) }},
		{"user mute option", func(s *cacheSet) (any, error) { return answer(s.user.GetUserGlobalRecvMsgOpt(cacheCtx, "alice")) },
			func(s *cacheSet) error { return exec(s.user.DelUsersGlobalRecvMsgOpt("alice")) }},
		{"friend IDs", func(s *cacheSet) (any, error) { return answer(s.friend.GetFriendIDs(cacheCtx, "alice")) },
			func(s *cacheSet) error { return exec(s.friend.DelFriendIDs("alice")) }},
		{"friend", func(s *cacheSet) (any, error) { return answer(s.friend.GetFriend(cacheCtx, "alice", "bob")) },
			func(s *cacheSet) error { return exec(s.friend.DelFriend("alice", "bob")) }},
		{"friend, dropped with the owner's list", func(s *cacheSet) (any, error) { return answer(s.friend.GetFriend(cacheCtx, "alice", "bob")) },
			func(s *cacheSet) error { return exec(s.friend.DelFriends("alice", []string{"bob"})) }},
		{"friend, dropped for all owners", func(s *cacheSet) (any, error) { return answer(s.friend.GetFriend(cacheCtx, "alice", "bob")) },
			func(s *cacheSet) error { return exec(s.friend.DelOwner("bob", []string{"alice"})) }},
		{"friend version", func(s *cacheSet) (any, error) { return answer(s.friend.FindMaxFriendVersion(cacheCtx, "alice")) },
			func(s *cacheSet) error { return exec(s.friend.DelMaxFriendVersion("alice")) }},
		{"blacklist", func(s *cacheSet) (any, error) { return answer(s.black.GetBlackIDs(cacheCtx, "alice")) },
			func(s *cacheSet) error { return exec(s.black.DelBlackIDs(cacheCtx, "alice")) }},
		{"conversation IDs", func(s *cacheSet) (any, error) {
			return answer(s.conversation.GetUserConversationIDs(cacheCtx, "alice"))
		},
			func(s *cacheSet) error { return exec(s.conversation.DelConversationIDs("alice")) }},
		{"conversation IDs hash", func(s *cacheSet) (any, error) {
			return answer(s.conversation.GetUserConversationIDsHash(cacheCtx, "alice"))
		},
			func(s *cacheSet) error {
				return exec(s.conversation.DelConversationIDs("alice").DelUserConversationIDsHash("alice"))
			}},
		{"muted conversations", func(s *cacheSet) (any, error) {
			return answer(s.conversation.GetUserNotNotifyConversationIDs(cacheCtx, "alice"))
		},
			func(s *cacheSet) error { return exec(s.conversation.DelConversationNotNotifyMessageUserIDs("alice")) }},
		{"pinned conversations", func(s *cacheSet) (any, error) {
			return answer(s.conversation.GetPinnedConversationIDs(cacheCtx, "alice"))
		},
			func(s *cacheSet) error { return exec(s.conversation.DelUserPinnedConversations("alice")) }},
		{"conversation", func(s *cacheSet) (any, error) { return answer(s.conversation.GetConversation(cacheCtx, "alice", "c")) },
			func(s *cacheSet) error { return exec(s.conversation.DelConversations("alice", "c")) }},
		{"conversations", func(s *cacheSet) (any, error) {
			return answer(s.conversation.GetConversations(cacheCtx, "alice", []string{"c"}))
		},
			func(s *cacheSet) error { return exec(s.conversation.DelUsersConversation("c", "alice")) }},
		{"conversation mute option", func(s *cacheSet) (any, error) {
			return answer(s.conversation.GetUserRecvMsgOpt(cacheCtx, "alice", "c"))
		},
			func(s *cacheSet) error { return exec(s.conversation.DelUserRecvMsgOpt("alice", "c")) }},
		{"users who muted a conversation", func(s *cacheSet) (any, error) {
			return answer(s.conversation.GetConversationNotReceiveMessageUserIDs(cacheCtx, "c"))
		},
			func(s *cacheSet) error { return exec(s.conversation.DelConversationNotReceiveMessageUserIDs("c")) }},
		{"conversation version", func(s *cacheSet) (any, error) {
			return answer(s.conversation.FindMaxConversationUserVersion(cacheCtx, "alice"))
		},
			func(s *cacheSet) error { return exec(s.conversation.DelConversationVersionUserIDs("alice")) }},
		{"group", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupInfo(cacheCtx, "g")) },
			func(s *cacheSet) error { return exec(s.group.DelGroupsInfo("g")) }},
		{"groups", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupsInfo(cacheCtx, []string{"g"})) },
			func(s *cacheSet) error { return exec(s.group.DelGroupsInfo("g")) }},
		{"group member IDs", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupMemberIDs(cacheCtx, "g")) },
			func(s *cacheSet) error { return exec(s.group.DelGroupMemberIDs("g")) }},
		{"group members hash", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupMembersHash(cacheCtx, "g")) },
			func(s *cacheSet) error { return exec(s.group.DelGroupMembersHash("g")) }},
		{"joined groups", func(s *cacheSet) (any, error) { return answer(s.group.GetJoinedGroupIDs(cacheCtx, "alice")) },
			func(s *cacheSet) error { return exec(s.group.DelJoinedGroupID("alice")) }},
		{"group member", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupMemberInfo(cacheCtx, "g", "bob")) },
			func(s *cacheSet) error { return exec(s.group.DelGroupMembersInfo("g", "bob")) }},
		{"group member number", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupMemberNum(cacheCtx, "g")) },
			func(s *cacheSet) error { return exec(s.group.DelGroupsMemberNum("g")) }},
		{"group member numbers", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupMemberNums(cacheCtx, []string{"g"})) },
			func(s *cacheSet) error { return exec(s.group.DelGroupsMemberNum("g")) }},
		{"group owner", func(s *cacheSet) (any, error) { return answer(s.group.GetGroupOwner(cacheCtx, "g")) },
			func(s *cacheSet) error {
				return exec(s.group.DelGroupAllRoleLevel("g").DelGroupMembersInfo("g", "boss"))
			}},
		{"group version", func(s *cacheSet) (any, error) { return answer(s.group.FindMaxGroupMemberVersion(cacheCtx, "g")) },
			func(s *cacheSet) error { return exec(s.group.DelMaxGroupMemberVersion("g")) }},
		{"group versions", func(s *cacheSet) (any, error) {
			return answer(s.group.BatchFindMaxGroupMemberVersion(cacheCtx, []string{"g"}))
		},
			func(s *cacheSet) error { return exec(s.group.DelMaxGroupMemberVersion("g")) }},
		{"joined groups version", func(s *cacheSet) (any, error) { return answer(s.group.FindMaxJoinGroupVersion(cacheCtx, "alice")) },
			func(s *cacheSet) error { return exec(s.group.DelMaxJoinGroupVersion("alice")) }},
		{"user max seq", func(s *cacheSet) (any, error) { return answer(s.seqUser.GetUserMaxSeq(cacheCtx, "c", "alice")) },
			func(s *cacheSet) error { return s.seqUser.SetUserMaxSeq(cacheCtx, "c", "alice", 1) }},
		{"user min seq", func(s *cacheSet) (any, error) { return answer(s.seqUser.GetUserMinSeq(cacheCtx, "c", "alice")) },
			func(s *cacheSet) error { return s.seqUser.SetUserMinSeq(cacheCtx, "c", "alice", 1) }},
		{"conversation min seq", func(s *cacheSet) (any, error) { return answer(s.seq.GetMinSeq(cacheCtx, "c")) },
			func(s *cacheSet) error { return s.seq.SetMinSeq(cacheCtx, "c", 1) }},
		{"client config", func(s *cacheSet) (any, error) { return answer(s.config.GetUserConfig(cacheCtx, "alice")) },
			func(s *cacheSet) error { return s.config.DeleteUserCache(cacheCtx, []string{"alice"}) }},
		{"object", func(s *cacheSet) (any, error) { return answer(s.object.GetName(cacheCtx, "minio", "a.png")) },
			func(s *cacheSet) error { return exec(s.object.DelObjectName("minio", "a.png")) }},
		{"stored file", func(s *cacheSet) (any, error) {
			return answer(NewS3Cache(s.rdb, s.other).GetKey(cacheCtx, "minio", "k"))
		},
			func(s *cacheSet) error { return NewS3Cache(s.rdb, s.other).DelS3Key(cacheCtx, "minio", "k") }},
		{"message", func(s *cacheSet) (any, error) { return answer(s.msg.GetMessageBySeqs(cacheCtx, "c", []int64{7})) },
			func(s *cacheSet) error { return s.msg.DelMessageBySeqs(cacheCtx, "c", []int64{7}) }},
		{"image info", func(s *cacheSet) (any, error) {
			return answer(s.image.GetImageObjectKeyInfo(cacheCtx, "k", func(context.Context) (*minio.ImageInfo, error) {
				n, err := s.db.next()
				return &minio.ImageInfo{IsImg: true, Width: n}, err
			}))
		}, func(s *cacheSet) error { return s.image.DelObjectImageInfoKey(cacheCtx, "k") }},
		{"thumbnail", func(s *cacheSet) (any, error) {
			return answer(s.image.GetThumbnailKey(cacheCtx, "k", "png", 1, 2, func(context.Context) (string, error) {
				n, err := s.db.next()
				return fmt.Sprint(n), err
			}))
		}, func(s *cacheSet) error { return s.image.DelImageThumbnailKey(cacheCtx, "k", "png", 1, 2) }},
	}
}

// Every cached value is read from the database once, stays until it is dropped, and dropping it
// uses the same key as reading it. Errors are returned and not cached.
func TestCacheRoundTrip(t *testing.T) {
	for _, tt := range cachedReads() {
		t.Run(tt.name, func(t *testing.T) {
			s := newCacheSet(newMemRedis())
			s.db.err = errCacheTest
			_, err := tt.read(s)
			require.ErrorIs(t, err, errCacheTest)
			s.db.err = nil

			first, err := tt.read(s)
			require.NoError(t, err)
			reads := s.db.reads
			require.NotZero(t, reads, "the failed read must not be cached")
			again, err := tt.read(s)
			require.NoError(t, err)
			require.Equal(t, first, again)
			require.Equal(t, reads, s.db.reads, "answered from the cache")

			require.NoError(t, tt.drop(s))
			fresh, err := tt.read(s)
			require.NoError(t, err)
			require.Greater(t, s.db.reads, reads, "read again after the cache was dropped")
			require.NotEqual(t, first, fresh)

			s.rdb.failEval = true
			_, err = tt.read(s)
			require.ErrorIs(t, err, errCacheTest, "Redis is down")
			require.ErrorIs(t, tt.drop(s), errCacheTest)
		})
	}
}

func TestCacheWithoutRedisReadsTheDatabase(t *testing.T) {
	for _, tt := range cachedReads() {
		if tt.name == "stored file" {
			continue // the helper needs a Redis value
		}
		t.Run(tt.name, func(t *testing.T) {
			s := newCacheSet(nil)
			_, err := tt.read(s)
			require.NoError(t, err)
			reads := s.db.reads
			_, err = tt.read(s)
			require.NoError(t, err)
			require.Greater(t, s.db.reads, reads)
		})
	}
}

func TestCacheBatchRead_AsksTheDatabaseOnlyForMissingItems(t *testing.T) {
	s := newCacheSet(newMemRedis())
	_, err := s.user.GetUsersInfo(cacheCtx, []string{"alice"})
	require.NoError(t, err)
	users, err := s.user.GetUsersInfo(cacheCtx, []string{"alice", "bob", "bob", "nobody"})
	require.NoError(t, err)
	got := map[string]string{}
	for _, u := range users {
		got[u.UserID] = u.Nickname
	}
	require.Equal(t, map[string]string{"alice": "1", "bob": "2"}, got, "bob once, nobody left out")
	require.Len(t, users, 2)
	users, err = s.user.GetUsersInfo(cacheCtx, nil)
	require.NoError(t, err)
	require.Empty(t, users)
	require.Equal(t, 2, s.db.reads)
}

func TestCacheRead_BrokenValueIsReported(t *testing.T) {
	s := newCacheSet(newMemRedis())
	key := cachekey.GetUserInfoKey("alice")
	s.rdb.hash(key)["value"] = "{broken"
	_, err := s.user.GetUserInfo(cacheCtx, "alice")
	require.Error(t, err)
	_, err = s.user.GetUsersInfo(cacheCtx, []string{"alice"})
	require.Error(t, err)
	s.rdb.hash(key)["value"] = ""
	_, err = s.user.GetUserInfo(cacheCtx, "alice")
	require.True(t, errs.ErrRecordNotFound.Is(err))
	require.Zero(t, s.db.reads)
}

func TestCacheDelete_TellsOtherServersAboutLocallyCachedKeys(t *testing.T) {
	localcache.InitLocalCache(cacheTopics)
	s := newCacheSet(newMemRedis())
	require.NoError(t, s.group.DelGroupsInfo("g", "g").DelGroupsMemberNum("g").ChainExecDel(cacheCtx))
	keys, _ := json.Marshal([]string{cachekey.GetGroupInfoKey("g")})
	require.Equal(t, []string{"group " + string(keys)}, s.rdb.published, "the member number is not cached locally")
	require.NoError(t, s.group.CloneGroupCache().ChainExecDel(cacheCtx))
	require.Len(t, s.rdb.published, 1, "nothing to delete, nothing to publish")
}

func TestCacheDelete_ChainKeepsTheOriginalEmpty(t *testing.T) {
	s := newCacheSet(newMemRedis())
	_ = s.friend.DelFriendIDs("alice")
	require.NoError(t, s.friend.ChainExecDel(cacheCtx))
	require.Empty(t, s.rdb.hashes)
}

func TestCacheGroup_MembersByRole(t *testing.T) {
	s := newCacheSet(newMemRedis())
	members, err := s.group.GetGroupRolesLevelMemberInfo(cacheCtx, "g", []int32{constant.GroupOwner, constant.GroupOrdinaryUsers})
	require.NoError(t, err)
	require.Len(t, members, 2)
	_, err = s.group.GetGroupOwner(cacheCtx, "empty")
	require.True(t, errs.ErrRecordNotFound.Is(err))

	owners, err := s.group.GetGroupsOwner(cacheCtx, []string{"g2", "empty", "g1"})
	require.NoError(t, err)
	require.Len(t, owners, 2, "a group without an owner is left out")
	require.Equal(t, []string{"g2 boss", "g1 boss"}, []string{owners[0].GroupID + " " + owners[0].UserID, owners[1].GroupID + " " + owners[1].UserID})

	all, err := s.group.GetAllGroupMembersInfo(cacheCtx, "g")
	require.NoError(t, err)
	require.Len(t, all, 1)
	s.db.err = errCacheTest
	_, err = s.group.GetGroupsOwner(cacheCtx, []string{"g3"})
	require.ErrorIs(t, err, errCacheTest)
}

func TestCacheGroup_MembershipsOfOneUser(t *testing.T) {
	s := newCacheSet(newMemRedis())
	list, err := s.group.FindGroupMemberUser(cacheCtx, []string{"g1", "g2"}, "bob")
	require.NoError(t, err)
	require.Len(t, list, 2)
	list, err = s.group.FindGroupMemberUser(cacheCtx, nil, "bob")
	require.NoError(t, err)
	require.Len(t, list, 2, "no IDs means all joined groups")
	require.Equal(t, "bob", list[0].UserID)
}

func TestCacheGroup_HashMap(t *testing.T) {
	s := newCacheSet(newMemRedis())
	got, err := s.group.GetGroupMemberHashMap(cacheCtx, []string{"g"})
	require.NoError(t, err)
	require.EqualValues(t, 1, got["g"].Hash)
	require.EqualValues(t, 2, got["g"].MemberNum)
	noHash := NewGroupCacheRedis(s.rdb, cacheTopics, nil, nil, nil, nil)
	_, err = noHash.GetGroupMembersHash(cacheCtx, "g")
	require.Error(t, err)
	_, err = noHash.GetGroupMemberHashMap(cacheCtx, []string{"g"})
	require.Error(t, err)
}

func TestCacheClientConfig_UserValuesOverrideTheDefaults(t *testing.T) {
	s := newCacheSet(newMemRedis())
	got, err := s.config.GetUserConfig(cacheCtx, "alice")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"shared": "default", "color": "alice", "read": "2"}, got)
	got, err = s.config.GetUserConfig(cacheCtx, "")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"shared": "default", "color": "default"}, got, "the defaults are not changed by a user's values")
}

func TestCacheConversation_AllOfAUser(t *testing.T) {
	s := newCacheSet(newMemRedis())
	list, err := s.conversation.GetUserAllConversations(cacheCtx, "alice")
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, "id1", list[0].ConversationID)
}

func TestCacheReadSeq_NeverGoesBack(t *testing.T) {
	s := newCacheSet(newMemRedis())
	s.db.reads = 9 // the database says 10
	for _, tt := range []struct{ set, want int64 }{{5, 10}, {10, 10}, {12, 12}, {11, 12}} {
		require.NoError(t, s.seqUser.SetUserReadSeq(cacheCtx, "c", "alice", tt.set))
		got, err := s.seqUser.GetUserReadSeq(cacheCtx, "c", "alice")
		require.NoError(t, err)
		require.Equal(t, tt.want, got)
	}
	require.Empty(t, s.other.set, "the database is written by its own queue")
	require.NoError(t, s.seqUser.SetUserReadSeqToDB(cacheCtx, "c", "alice", 12))
	require.Equal(t, []string{"read c alice 12"}, s.other.set)

	seqs, err := s.seqUser.GetUserReadSeqs(cacheCtx, "alice", []string{"c", "d", "never-read"})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"c": 12, "d": 11}, seqs)

	noRedis := newCacheSet(nil)
	require.NoError(t, noRedis.seqUser.SetUserReadSeq(cacheCtx, "c", "alice", 5))
	require.Equal(t, []string{"read c alice 5"}, noRedis.other.set)
	s.db.err = errCacheTest
	require.ErrorIs(t, s.seqUser.SetUserReadSeq(cacheCtx, "new", "alice", 5), errCacheTest)
}

func TestCacheMinSeqs_AreWrittenToTheDatabaseFirst(t *testing.T) {
	s := newCacheSet(newMemRedis())
	require.NoError(t, s.seqUser.SetUserMinSeqs(cacheCtx, "alice", map[string]int64{"c": 3, "d": 4}))
	require.NoError(t, s.seq.SetMinSeqs(cacheCtx, map[string]int64{"c": 5}))
	require.ElementsMatch(t, []string{"min c alice 3", "min d alice 4", "conversation min c 5"}, s.other.set)
	require.NoError(t, s.seq.SetMinSeqs(cacheCtx, nil))
	s = newCacheSet(newMemRedis())
	s.db.err = errCacheTest
	require.ErrorIs(t, s.seqUser.SetUserMinSeqs(cacheCtx, "alice", map[string]int64{"c": 3}), errCacheTest)
	require.ErrorIs(t, s.seqUser.SetUserMaxSeq(cacheCtx, "c", "alice", 3), errCacheTest)
	require.ErrorIs(t, s.seq.SetMinSeqs(cacheCtx, map[string]int64{"c": 5}), errCacheTest)
	require.Empty(t, s.rdb.hashes)
}

func TestCacheMessages(t *testing.T) {
	s := newCacheSet(newMemRedis())
	require.NoError(t, s.msg.SetMessageBySeqs(cacheCtx, "c", []*model.MsgInfoModel{
		{Msg: &model.MsgDataModel{Seq: 1, Content: "cached"}},
		{Msg: &model.MsgDataModel{Seq: 2, Content: "stream", ContentType: constant.Stream, ClientMsgID: "m2"}},
		nil, {}, {Msg: &model.MsgDataModel{Seq: 0}}, {Msg: &model.MsgDataModel{Seq: -1}},
	}))
	require.Len(t, s.rdb.hashes, 3, "two messages and the index of the stream message")
	require.Equal(t, "2", s.rdb.hashes[cachekey.GetMsgSeqKey("c", "m2")]["plain"])

	msgs, err := s.msg.GetMessageBySeqs(cacheCtx, "c", []int64{1, 3, 100})
	require.NoError(t, err)
	got := map[int64]string{}
	for _, m := range msgs {
		got[m.Msg.Seq] = m.Msg.Content
	}
	require.Equal(t, map[int64]string{1: "cached", 3: "1"}, got, "an unknown seq is left out")
	msgs, err = s.msg.GetMessageBySeqs(cacheCtx, "c", nil)
	require.NoError(t, err)
	require.Empty(t, msgs)
	require.NoError(t, s.msg.DelMessageBySeqs(cacheCtx, "c", nil))
}
