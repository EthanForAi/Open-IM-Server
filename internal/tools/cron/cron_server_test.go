package cron

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	pbconversation "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/third"
	"github.com/openimsdk/tools/discovery"
	"github.com/openimsdk/tools/mcontext"
)

// All tests here start with TestCron: TestName in cron_test.go of this package talks to real services.

var errCronStub = errors.New("dependency is down")

// cronStubRPC answers each cleanup call with the next count and fails when there is none left.
type cronStubRPC struct {
	counts  []int32
	endless bool // the last count is repeated

	calls   []any
	opIDs   []string
	opUsers []string
}

func (r *cronStubRPC) next(ctx context.Context, in any) (int32, error) {
	r.calls = append(r.calls, in)
	r.opIDs = append(r.opIDs, mcontext.GetOperationID(ctx))
	r.opUsers = append(r.opUsers, mcontext.GetOpUserID(ctx))
	if len(r.counts) == 0 {
		return 0, errCronStub
	}
	n := r.counts[0]
	if !r.endless || len(r.counts) > 1 {
		r.counts = r.counts[1:]
	}
	return n, nil
}

type cronStubMsg struct {
	msg.MsgClient
	*cronStubRPC
}

func (r cronStubMsg) DestructMsgs(ctx context.Context, in *msg.DestructMsgsReq, _ ...grpc.CallOption) (*msg.DestructMsgsResp, error) {
	n, err := r.next(ctx, in)
	if err != nil {
		return nil, err
	}
	return &msg.DestructMsgsResp{Count: n}, nil
}

type cronStubThird struct {
	third.ThirdClient
	*cronStubRPC
}

func (r cronStubThird) DeleteOutdatedData(ctx context.Context, in *third.DeleteOutdatedDataReq, _ ...grpc.CallOption) (*third.DeleteOutdatedDataResp, error) {
	n, err := r.next(ctx, in)
	if err != nil {
		return nil, err
	}
	return &third.DeleteOutdatedDataResp{Count: n}, nil
}

type cronStubConversation struct {
	pbconversation.ConversationClient
	*cronStubRPC
}

func (r cronStubConversation) ClearUserConversationMsg(ctx context.Context, in *pbconversation.ClearUserConversationMsgReq, _ ...grpc.CallOption) (*pbconversation.ClearUserConversationMsgResp, error) {
	n, err := r.next(ctx, in)
	if err != nil {
		return nil, err
	}
	return &pbconversation.ClearUserConversationMsgResp{Count: n}, nil
}

type cronStubLocker struct {
	names []string
	held  bool
}

func (l *cronStubLocker) ExecuteWithLock(_ context.Context, name string, task func()) {
	l.names = append(l.names, name)
	if !l.held {
		task()
	}
}

func newCronStub(counts ...int32) (*cronServer, *cronStubRPC, *cronStubLocker) {
	rpc, locker := &cronStubRPC{counts: counts}, &cronStubLocker{}
	return &cronServer{
		ctx: mcontext.SetOpUserID(context.Background(), "imAdmin"),
		config: &Config{CronTask: config.CronTask{
			CronExecuteTime: "0 2 * * *", RetainChatRecords: 365, FileExpireTime: 180, DeleteObjectType: []string{"msg-file", "sdklog"},
		}},
		cron: cron.New(), locker: locker,
		msgClient: cronStubMsg{cronStubRPC: rpc}, thirdClient: cronStubThird{cronStubRPC: rpc}, conversationClient: cronStubConversation{cronStubRPC: rpc},
	}, rpc, locker
}

func TestCronTasks_Batches(t *testing.T) {
	for _, task := range []struct {
		name, opID string
		batch      int32
		run        func(*cronServer)
	}{
		{"messages", "cron_msg_", 50, (*cronServer).deleteMsg},
		{"files", "cron_s3_", 100, (*cronServer).clearS3},
		{"user messages", "cron_user_msg_", 100, (*cronServer).clearUserMsg},
	} {
		full := task.batch
		for _, tt := range []struct {
			name    string
			counts  []int32
			endless bool
			calls   int
		}{
			{"nothing to do", []int32{0}, false, 1},
			{"less than one batch", []int32{full - 1}, false, 1},
			{"exactly one batch", []int32{full, 0}, false, 2},
			{"several batches", []int32{full, full, 1}, false, 3},
			{"fails at once", nil, false, 1},
			{"fails in the second batch", []int32{full}, false, 2},
			{"endless work is stopped", []int32{full}, true, 10000},
		} {
			t.Run(task.name+"/"+tt.name, func(t *testing.T) {
				srv, rpc, _ := newCronStub(tt.counts...)
				rpc.endless = tt.endless
				task.run(srv)
				require.Len(t, rpc.calls, tt.calls)
				prefix := fmt.Sprintf("%s%d_", task.opID, os.Getpid())
				require.True(t, strings.HasPrefix(rpc.opIDs[0], prefix), rpc.opIDs[0])
				require.Equal(t, "imAdmin", rpc.opUsers[0], "the services only accept an admin")
			})
		}
	}
}

func TestCronTasks_Requests(t *testing.T) {
	const day = 24 * time.Hour
	near := func(want time.Time, got int64) {
		t.Helper()
		require.WithinDuration(t, want, time.UnixMilli(got), time.Minute)
	}
	srv, rpc, _ := newCronStub(50, 0)
	srv.deleteMsg()
	first := rpc.calls[0].(*msg.DestructMsgsReq)
	near(time.Now().Add(-365*day), first.Timestamp)
	require.EqualValues(t, 50, first.Limit)
	require.Equal(t, first.Timestamp, rpc.calls[1].(*msg.DestructMsgsReq).Timestamp, "the limit does not move while the task runs")
	require.NotEqual(t, rpc.opIDs[0], rpc.opIDs[1])

	srv, rpc, _ = newCronStub(0)
	srv.clearS3()
	files := rpc.calls[0].(*third.DeleteOutdatedDataReq)
	near(time.Now().Add(-180*day), files.ExpireTime)
	require.EqualValues(t, 100, files.Limit)
	require.Equal(t, []string{"msg-file", "sdklog"}, files.ObjectGroup)
	require.NoError(t, files.Check())

	srv, rpc, _ = newCronStub(0)
	srv.clearUserMsg()
	user := rpc.calls[0].(*pbconversation.ClearUserConversationMsgReq)
	near(time.Now(), user.Timestamp)
	require.EqualValues(t, 100, user.Limit)
	require.NoError(t, user.Check())
}

func TestCronRegister(t *testing.T) {
	for _, tt := range []struct {
		name     string
		register func(*cronServer) error
		change   func(*config.CronTask)
		lock     string // empty when the task is disabled
	}{
		{"files", (*cronServer).registerClearS3, func(*config.CronTask) {}, "clearS3"},
		{"files never expire", (*cronServer).registerClearS3, func(c *config.CronTask) { c.FileExpireTime = 0 }, ""},
		{"negative file expiry", (*cronServer).registerClearS3, func(c *config.CronTask) { c.FileExpireTime = -1 }, ""},
		{"no file types", (*cronServer).registerClearS3, func(c *config.CronTask) { c.DeleteObjectType = nil }, ""},
		{"messages", (*cronServer).registerDeleteMsg, func(*config.CronTask) {}, "deleteMsg"},
		{"messages are kept forever", (*cronServer).registerDeleteMsg, func(c *config.CronTask) { c.RetainChatRecords = 0 }, ""},
		{"user messages", (*cronServer).registerClearUserMsg, func(*config.CronTask) {}, "clearUserMsg"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv, rpc, locker := newCronStub(0)
			tt.change(&srv.config.CronTask)
			require.NoError(t, tt.register(srv))
			if tt.lock == "" {
				require.Empty(t, srv.cron.Entries())
				return
			}
			require.Len(t, srv.cron.Entries(), 1)
			job := srv.cron.Entries()[0].Job
			job.Run()
			require.Equal(t, []string{tt.lock}, locker.names)
			require.Len(t, rpc.calls, 1)
			locker.held = true
			job.Run()
			require.Len(t, rpc.calls, 1, "nothing runs while another instance has the lock")
		})
	}
	for _, register := range []func(*cronServer) error{(*cronServer).registerClearS3, (*cronServer).registerDeleteMsg, (*cronServer).registerClearUserMsg} {
		srv, _, _ := newCronStub()
		srv.config.CronTask.CronExecuteTime = "not a schedule"
		require.Error(t, register(srv))
		require.Empty(t, srv.cron.Entries())
	}
}

// ---- Start ----

type cronStubDiscovery struct {
	discovery.SvcDiscoveryRegistry
	missing string
	asked   []string
}

func (d *cronStubDiscovery) GetConn(_ context.Context, name string, _ ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	d.asked = append(d.asked, name)
	if name == d.missing {
		return nil, errCronStub
	}
	return nil, nil
}

func cronStartConfig(retain int) *Config {
	conf := &Config{CronTask: config.CronTask{RetainChatRecords: retain, FileExpireTime: 180, DeleteObjectType: []string{"msg-file"}, CronExecuteTime: "0 2 * * *"}}
	conf.Share.IMAdminUser.UserIDs = []string{"imAdmin"}
	conf.Discovery.RpcService = config.RpcService{Msg: "msg", Third: "third", Conversation: "conversation"}
	return conf
}

func TestCronStart_FailsWithoutAService(t *testing.T) {
	for _, service := range []string{"msg", "third", "conversation"} {
		client := &cronStubDiscovery{missing: service}
		require.ErrorIs(t, Start(context.Background(), cronStartConfig(1), client, nil), errCronStub, service)
	}
}

func TestCronStart_NeedsAnAdministrator(t *testing.T) {
	conf := cronStartConfig(1)
	conf.Share.IMAdminUser.UserIDs = nil
	require.ErrorContains(t, Start(context.Background(), conf, &cronStubDiscovery{}, nil), "imAdminUser")
}

func TestCronStart_DisabledWaitsForShutdown(t *testing.T) {
	for _, retain := range []int{0, -1} {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client := &cronStubDiscovery{missing: "msg"}
		done := make(chan error, 1)
		go func() { done <- Start(ctx, cronStartConfig(retain), client, nil) }()
		select {
		case err := <-done:
			t.Fatalf("returned before the shutdown: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("still running after the shutdown")
		}
		require.Empty(t, client.asked)
	}
}

// ---- Redis lock ----

// cronStubRedis implements the two commands of the lock.
type cronStubRedis struct {
	redis.UniversalClient
	values    map[string]string
	ttl       time.Duration
	lockErr   error
	unlockErr error
}

func (r *cronStubRedis) SetNX(ctx context.Context, key string, value any, ttl time.Duration) *redis.BoolCmd {
	if r.lockErr != nil {
		return redis.NewBoolResult(false, r.lockErr)
	}
	r.ttl = ttl
	_, used := r.values[key]
	if !used {
		r.values[key] = value.(string)
	}
	return redis.NewBoolResult(!used, nil)
}

// EvalSha stands for the unlock script: delete the key if it still has the value of the owner.
func (r *cronStubRedis) EvalSha(ctx context.Context, _ string, keys []string, args ...any) *redis.Cmd {
	if err := ctx.Err(); err != nil {
		return redis.NewCmdResult(nil, err)
	}
	if r.unlockErr != nil {
		return redis.NewCmdResult(nil, r.unlockErr)
	}
	if r.values[keys[0]] != args[0] {
		return redis.NewCmdResult(int64(0), nil)
	}
	delete(r.values, keys[0])
	return redis.NewCmdResult(int64(1), nil)
}

func TestCronRedisLocker(t *testing.T) {
	const key = "CRON_LOCKED:deleteMsg"
	newLocker := func() (*RedisLocker, *cronStubRedis) {
		rdb := &cronStubRedis{values: map[string]string{}}
		return NewRedisLocker(rdb), rdb
	}
	ctx := context.Background()

	t.Run("runs once and releases", func(t *testing.T) {
		locker, rdb := newLocker()
		var owners []string
		for range 2 {
			locker.ExecuteWithLock(ctx, "deleteMsg", func() {
				require.Contains(t, rdb.values, key)
				owners = append(owners, rdb.values[key])
				locker.ExecuteWithLock(ctx, "deleteMsg", func() { t.Error("ran twice at the same time") })
				require.Contains(t, rdb.values, key, "the loser must not release the lock")
			})
			require.Empty(t, rdb.values)
		}
		require.Len(t, owners, 2)
		require.NotEqual(t, owners[0], owners[1])
		require.Equal(t, 5*time.Minute, rdb.ttl, "a crashed instance does not block forever")
	})
	t.Run("tasks do not block each other", func(t *testing.T) {
		locker, _ := newLocker()
		ran := false
		locker.ExecuteWithLock(ctx, "deleteMsg", func() { locker.ExecuteWithLock(ctx, "clearS3", func() { ran = true }) })
		require.True(t, ran)
	})
	t.Run("keeps the lock of a later owner", func(t *testing.T) {
		locker, rdb := newLocker()
		locker.ExecuteWithLock(ctx, "deleteMsg", func() { rdb.values[key] = "other instance" }) // the lease ran out
		require.Equal(t, "other instance", rdb.values[key])
	})
	t.Run("does not run when Redis is down", func(t *testing.T) {
		locker, rdb := newLocker()
		rdb.lockErr = errCronStub
		locker.ExecuteWithLock(ctx, "deleteMsg", func() { t.Error("ran without the lock") })
	})
	t.Run("a failed release is not fatal", func(t *testing.T) {
		locker, rdb := newLocker()
		rdb.unlockErr = errCronStub
		ran := false
		locker.ExecuteWithLock(ctx, "deleteMsg", func() { ran = true })
		require.True(t, ran)
	})
	t.Run("releases when the server stops during the task", func(t *testing.T) {
		locker, rdb := newLocker()
		ctx, cancel := context.WithCancel(ctx)
		locker.ExecuteWithLock(ctx, "deleteMsg", cancel)
		require.Empty(t, rdb.values, "the task would be skipped for 5 minutes after a restart")
	})
	t.Run("releases after a panic", func(t *testing.T) {
		locker, rdb := newLocker()
		require.Panics(t, func() { locker.ExecuteWithLock(ctx, "deleteMsg", func() { panic("task") }) })
		require.Empty(t, rdb.values)
	})
}
