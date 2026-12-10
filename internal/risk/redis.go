// 本文件是风控的 Redis 实现：令牌桶频控与日累计（蓝图 T7.3）。
//
// # 为什么令牌桶必须是一个 Lua 脚本
//
// 「读剩余令牌 → 判断 → 扣减 → 写回」四步如果分四次往返，
// 两个并发请求会读到同一个剩余值、都判断通过、都扣减，
// 结果就是超发。Redis 单线程执行 Lua，整个判断扣减是一个原子操作。
//
// 这与 nonce 分配器是同一个道理：需要「读-改-写」原子性的地方，
// 要么用单条原子命令，要么用脚本/事务，不能用多条命令拼。
//
// # 键的设计
//
//	risk:rate:<account>                     令牌桶（hash: tokens / ts）
//	risk:daily:<account>:<asset>:<YYYY-MM-DD> 日累计（UTC 日期，string 金额）
//
// 日累计用 UTC 日期作键的一部分而不是 TTL 过期：
// 跨时区部署时「今天」只有一个定义，且键本身可读，排查时一眼能看出是哪天。
package risk

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketScript 是令牌桶的原子实现。
//
// KEYS[1] = 桶键
// ARGV[1] = 容量 burst
// ARGV[2] = 每秒补充 rate
// ARGV[3] = 本次请求令牌数 n
// ARGV[4] = 当前时间（毫秒）
//
// 返回 {ok(0/1), remaining}
const tokenBucketScript = `
local burst = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local n = tonumber(ARGV[3])
local now = tonumber(ARGV[4])

local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then
  tokens = burst
  ts = now
end

local elapsed = math.max(0, now - ts) / 1000.0
tokens = math.min(burst, tokens + elapsed * rate)

local ok = 0
if tokens >= n then
  tokens = tokens - n
  ok = 1
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
-- 桶闲置两倍填满时间后过期，避免无限增长的键
local ttl = math.ceil(burst / rate * 2)
if ttl < 60 then ttl = 60 end
redis.call('EXPIRE', KEYS[1], ttl)
return {ok, math.floor(tokens)}
`

// RedisRateLimiter 是基于 Redis Lua 的令牌桶。
type RedisRateLimiter struct {
	client *redis.Client
	burst  int64
	rate   float64
	now    func() time.Time
}

// NewRedisRateLimiter 构造 Redis 令牌桶。
func NewRedisRateLimiter(client *redis.Client, burst int64, perSec float64) *RedisRateLimiter {
	return &RedisRateLimiter{client: client, burst: burst, rate: perSec, now: time.Now}
}

// Allow 实现 RateLimiter。
func (l *RedisRateLimiter) Allow(ctx context.Context, key string, n int64) (bool, int64, error) {
	res, err := l.client.Eval(ctx, tokenBucketScript, []string{key},
		l.burst, l.rate, n, l.now().UnixMilli()).Slice()
	if err != nil {
		return false, 0, fmt.Errorf("risk: token bucket: %w", err)
	}
	if len(res) != 2 {
		return false, 0, fmt.Errorf("risk: token bucket returned %d values", len(res))
	}
	ok, _ := res[0].(int64)
	remaining, _ := res[1].(int64)
	return ok == 1, remaining, nil
}

// RedisDailyStore 是基于 Redis 的日累计。
type RedisDailyStore struct {
	client *redis.Client
}

// NewRedisDailyStore 构造 Redis 日累计。
func NewRedisDailyStore(client *redis.Client) *RedisDailyStore {
	return &RedisDailyStore{client: client}
}

// dailyAddScript 做任意精度十进制字符串加法。
//
// 为什么不用 INCRBY：它只接受 int64（约 9.2e18），而 wei 金额轻松超过 2^63。
// 为什么不用 INCRBYFLOAT：float64 只有 53 位精度，1 wei 的误差会累积。
// 金额必须是精确整数，所以脚本里用十进制字符串逐位相加。
const dailyAddScript = `
local function add(a, b)
  local i, j, carry, out = #a, #b, 0, {}
  while i > 0 or j > 0 or carry > 0 do
    local da = i > 0 and tonumber(a:sub(i, i)) or 0
    local db = j > 0 and tonumber(b:sub(j, j)) or 0
    local s = da + db + carry
    table.insert(out, 1, tostring(s % 10))
    carry = math.floor(s / 10)
    i = i - 1
    j = j - 1
  end
  return table.concat(out)
end

local cur = redis.call('GET', KEYS[1]) or '0'
local sum = add(cur, ARGV[1])
redis.call('SET', KEYS[1], sum)
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return sum
`

// Add 实现 DailyStore（Lua 大整数加法 + 刷新 TTL）。
func (s *RedisDailyStore) Add(ctx context.Context, key string, delta *big.Int, ttl time.Duration) (*big.Int, error) {
	res, err := s.client.Eval(ctx, dailyAddScript, []string{key}, delta.String(), ttl.Milliseconds()).Result()
	if err != nil {
		return nil, fmt.Errorf("risk: daily add: %w", err)
	}
	v, ok := new(big.Int).SetString(fmt.Sprint(res), 10)
	if !ok {
		return nil, fmt.Errorf("risk: daily add returned %v", res)
	}
	return v, nil
}

// Get 实现 DailyStore。
func (s *RedisDailyStore) Get(ctx context.Context, key string) (*big.Int, error) {
	raw, err := s.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return new(big.Int), nil
	}
	if err != nil {
		return nil, fmt.Errorf("risk: daily get: %w", err)
	}
	v, ok := new(big.Int).SetString(raw, 10)
	if !ok {
		return nil, fmt.Errorf("risk: daily value %q is not an integer", raw)
	}
	return v, nil
}

// ParseRedisURL 解析 REDIS_URL（空串返回错误）。
func ParseRedisURL(url string) (*redis.Options, error) {
	if url == "" {
		return nil, fmt.Errorf("risk: redis url is empty")
	}
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("risk: parse redis url: %w", err)
	}
	return opt, nil
}

// 编译期约束。
var (
	_ RateLimiter = (*RedisRateLimiter)(nil)
	_ DailyStore  = (*RedisDailyStore)(nil)
	_ RateLimiter = (*MemoryRateLimiter)(nil)
	_ DailyStore  = (*MemoryDailyStore)(nil)
)
