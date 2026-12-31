package redis

import (
	"context"
	"maps"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/log"
	"github.com/redis/go-redis/v9"
)

// The scripts use the hash fields of rockscache (value, lockUntil, lockOwner), because the same keys are also read
// with Fetch2 and deleted with TagAsDeleted2.
var (
	// lockMissingScript returns a state and a value for each key and locks the keys without a valid value.
	lockMissingScript = redis.NewScript(`-- lockMissing
local res = {}
for i, key in ipairs(KEYS) do
    local value = redis.call('HGET', key, 'value')
    local lockUntil = redis.call('HGET', key, 'lockUntil')
    if (lockUntil and tonumber(lockUntil) < tonumber(ARGV[1])) or (not lockUntil and not value) then
        redis.call('HSET', key, 'lockUntil', ARGV[2], 'lockOwner', ARGV[3])
        res[i] = {'locked', ''}
    elseif lockUntil then
        res[i] = {'busy', ''}
    else
        res[i] = {'found', value}
    end
end
return res
`)

	// storeLockedScript skips the keys that were deleted during the load. All others are stored and unlocked.
	storeLockedScript = redis.NewScript(`-- storeLocked
local n = #KEYS
for i, key in ipairs(KEYS) do
    if redis.call('HGET', key, 'lockOwner') == ARGV[1] then
        redis.call('HSET', key, 'value', ARGV[i + 1])
        redis.call('HDEL', key, 'lockUntil', 'lockOwner')
        redis.call('EXPIRE', key, ARGV[i + 1 + n])
    end
end
return n
`)

	unlockScript = redis.NewScript(`-- unlockBatch
for i, key in ipairs(KEYS) do
    if redis.call('HGET', key, 'lockOwner') == ARGV[1] then
        redis.call('HSET', key, 'lockUntil', 0)
        redis.call('HDEL', key, 'lockOwner')
        redis.call('EXPIRE', key, ARGV[2])
    end
end
return #KEYS
`)
)

// releaseTimeout limits storing and unlocking, which also run after the request was cancelled.
const releaseTimeout = 3 * time.Second

// fetchBatch returns the values of keys and calls load for the missing ones. Keys that load does not return are
// remembered as empty for a short time. All keys must be in the same slot.
//
// It replaces FetchBatch2 of rockscache. That stops storing at the first key that was deleted during the load and
// leaves the following ones locked, and it keeps its locks while it waits for the locks of other readers.
func (x *rocksCacheClient) fetchBatch(ctx context.Context, keys []string, expire time.Duration, load func(keys []string) (map[string]string, error)) (map[string]string, error) {
	values := make(map[string]string, len(keys))
	for {
		owner := uuid.New().String()
		found, locked, busy, err := x.lockMissing(ctx, keys, owner)
		if err != nil {
			return nil, err
		}
		maps.Copy(values, found)
		if len(locked) > 0 {
			loaded, err := x.loadLocked(ctx, locked, owner, expire, load)
			if err != nil {
				return nil, err
			}
			maps.Copy(values, loaded)
		}
		if len(busy) == 0 {
			return values, nil
		}
		// Others are loading these keys. No lock is held here, so readers can not block each other.
		keys = busy
		select {
		case <-ctx.Done():
			return nil, errs.WrapMsg(ctx.Err(), "wait for the cache", "keys", keys)
		case <-time.After(x.client.Options.LockSleep):
		}
	}
}

func (x *rocksCacheClient) lockMissing(ctx context.Context, keys []string, owner string) (found map[string]string, locked, busy []string, err error) {
	now := time.Now()
	res, err := lockMissingScript.Run(ctx, x.rdb, keys, now.Unix(), now.Add(x.client.Options.LockExpire).Unix(), owner).Slice()
	if err != nil {
		// The script may have run although the answer did not arrive.
		x.unlock(ctx, keys, owner)
		return nil, nil, nil, errs.WrapMsg(err, "lock cache keys", "keys", keys)
	}
	found = make(map[string]string, len(keys))
	for i, key := range keys {
		item := res[i].([]any)
		switch item[0].(string) {
		case "found":
			found[key] = item[1].(string)
		case "locked":
			locked = append(locked, key)
		default:
			busy = append(busy, key)
		}
	}
	return found, locked, busy, nil
}

// loadLocked loads the keys that owner has locked. The locks are gone when it returns, also after a failure.
func (x *rocksCacheClient) loadLocked(ctx context.Context, keys []string, owner string, expire time.Duration, load func(keys []string) (map[string]string, error)) (map[string]string, error) {
	stored := false
	defer func() {
		if !stored {
			x.unlock(ctx, keys, owner)
		}
	}()
	values, err := load(keys)
	if err != nil {
		return nil, err
	}
	args := make([]any, 1, 1+2*len(keys))
	args[0] = owner
	for _, key := range keys {
		args = append(args, values[key])
	}
	opts := &x.client.Options
	for _, key := range keys {
		// Keys that are loaded together must not expire together.
		ttl := expire - opts.Delay - time.Duration(rand.Float64()*opts.RandomExpireAdjustment*float64(expire))
		if values[key] == "" {
			ttl = opts.EmptyExpire
		}
		args = append(args, int(ttl/time.Second))
	}
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := storeLockedScript.Run(storeCtx, x.rdb, keys, args...).Err(); err != nil {
		log.ZWarn(ctx, "store cache keys", err, "keys", keys)
		return values, nil // the values are right, they are only not cached
	}
	stored = true
	return values, nil
}

func (x *rocksCacheClient) unlock(ctx context.Context, keys []string, owner string) {
	unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := unlockScript.Run(unlockCtx, x.rdb, keys, owner, int(x.client.Options.LockExpire/time.Second)).Err(); err != nil {
		log.ZWarn(ctx, "unlock cache keys", err, "keys", keys)
	}
}
