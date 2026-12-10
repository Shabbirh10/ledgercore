package service

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

var slidingWindowLua = redis.NewScript(`
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
local count = redis.call('ZCARD', key)
if count >= limit then
	local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
	local retry_us = window
	if #oldest >= 2 then
		retry_us = (tonumber(oldest[2]) + window) - now
		if retry_us < 1000 then
			retry_us = 1000
		end
	end
	return {0, 0, retry_us}
end

redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, math.ceil(window / 1000))
return {1, limit - count - 1, 0}
`)

type RedisRateLimiter struct {
	client *redis.Client
	limit  int
	window time.Duration
	seq    atomic.Uint64
}

func NewRedisRateLimiter(client *redis.Client, limit int, window time.Duration) *RedisRateLimiter {
	return &RedisRateLimiter{
		client: client,
		limit:  limit,
		window: window,
	}
}

func (r *RedisRateLimiter) Allow(ctx context.Context, identifier string) (bool, int, time.Duration, error) {
	nowUs := time.Now().UnixMicro()
	windowUs := r.window.Microseconds()
	seq := r.seq.Add(1)
	member := strconv.FormatInt(nowUs, 10) + "-" + strconv.FormatUint(seq, 10)
	key := "ratelimit:" + identifier

	res, err := slidingWindowLua.Run(ctx, r.client, []string{key}, nowUs, windowUs, r.limit, member).Result()
	if err != nil {
		return false, 0, 0, fmt.Errorf("run rate limit lua script: %w", err)
	}

	vals, ok := res.([]any)
	if !ok || len(vals) < 3 {
		return false, 0, 0, fmt.Errorf("unexpected rate limit script result: %T", res)
	}

	allowedInt := toInt64(vals[0])
	remaining := int(toInt64(vals[1]))
	retryUs := toInt64(vals[2])

	return allowedInt == 1, remaining, time.Duration(retryUs) * time.Microsecond, nil
}

func toInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case string:
		n, _ := strconv.ParseInt(t, 10, 64)
		return n
	default:
		return 0
	}
}
