package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const bucketScript = `
local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local tokens = {}
local windows = {}

for i = 1, #KEYS do
  local offset = (i - 1) * 3
  local window_ms = tonumber(ARGV[offset + 1])
  local limit = tonumber(ARGV[offset + 2])
  local burst = tonumber(ARGV[offset + 3])
  local result = redis.call('HMGET', KEYS[i], 'tokens', 'last_ms')
  local current = tonumber(result[1])
  local last_ms = tonumber(result[2])
  local rate = limit / (window_ms / 1000)
  if not current or not last_ms then
    current = burst
  else
    local elapsed = math.max(0, now_ms - last_ms) / 1000
    current = math.min(burst, current + elapsed * rate)
  end
  if current < 1 then
    return {0, math.ceil((1 - current) / rate), i}
  end
  tokens[i] = current - 1
  windows[i] = window_ms
end

for i = 1, #KEYS do
  redis.call('HSET', KEYS[i], 'tokens', tostring(tokens[i]), 'last_ms', tostring(now_ms))
  redis.call('PEXPIRE', KEYS[i], windows[i] * 2)
end
return {1, 0, 0}
`

type RedisStore struct {
	client *redis.Client
}

func NewRedisStore(client *redis.Client) *RedisStore {
	return &RedisStore{client: client}
}

func (s *RedisStore) Hit(ctx context.Context, key string, window time.Duration, limit int64, burst int64) (bool, time.Duration, error) {
	allowed, retryAfter, _, err := s.HitMany(ctx, []HitRequest{{Key: key, Window: window, Limit: limit, Burst: burst}})
	return allowed, retryAfter, err
}

func (s *RedisStore) HitMany(ctx context.Context, requests []HitRequest) (bool, time.Duration, string, error) {
	if len(requests) == 0 {
		return true, 0, "", nil
	}
	keys := make([]string, 0, len(requests))
	args := make([]interface{}, 0, len(requests)*3)
	for _, request := range requests {
		if request.Window <= 0 || request.Limit <= 0 || request.Burst <= 0 {
			return false, 0, request.Key, fmt.Errorf("%w: positive window, limit, and burst are required", ErrInvalidPolicy)
		}
		keys = append(keys, request.Key)
		args = append(args, request.Window.Milliseconds(), request.Limit, request.Burst)
	}

	res, err := s.client.Eval(ctx, bucketScript, keys, args...).Int64Slice()

	if err != nil {
		return false, 0, "", fmt.Errorf("redis eval: %w", err)
	}

	if len(res) != 3 {
		return false, 0, "", fmt.Errorf("unexpected redis response: %v", res)
	}

	allowed := res[0] == 1
	retryAfter := time.Duration(res[1]) * time.Second
	if allowed {
		return true, retryAfter, "", nil
	}
	index := int(res[2]) - 1
	if index < 0 || index >= len(requests) {
		return false, 0, "", fmt.Errorf("unexpected rejected key index: %d", res[2])
	}
	return false, retryAfter, requests[index].Key, nil
}
