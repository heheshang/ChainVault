// 本文件是风控的配置加载与内存实现（蓝图 T7.3 的 rules 部分）。
//
// 配置全部来自环境变量，缺失即关闭对应规则（而不是取一个"猜的默认值"）：
//
//	RISK_PER_TX_LIMIT    单笔上限（最小单位十进制整数）
//	RISK_DAILY_LIMIT    日累计上限
//	RISK_RATE_BURST     令牌桶容量
//	RISK_RATE_PER_SEC   每秒补充令牌数
//	RISK_DENY_LIST      逗号分隔的黑名单地址
//	RISK_ALLOW_LIST     逗号分隔的白名单地址
//
// 内存实现（MemoryDailyStore / MemoryRateLimiter）只用于测试与本地单进程：
// 它们的状态在进程退出后消失，多实例之间不共享。生产用 Redis（redis.go）
// 与 PostgreSQL（events.go）。
package risk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"
)

// EnvConfig 从 getenv 读取风控配置。
//
// 任一数值项格式错误都返回错误：把 "10OO0"（字母 O）静默解析成 0
// 等于关掉了限额，这是最不该发生的失败方式。
func EnvConfig(getenv func(string) string) (Config, Lists, error) {
	var (
		cfg   Config
		lists Lists
		err   error
	)
	if cfg.PerTxLimit, err = parseOptionalBig(getenv, "RISK_PER_TX_LIMIT"); err != nil {
		return Config{}, Lists{}, err
	}
	if cfg.DailyLimit, err = parseOptionalBig(getenv, "RISK_DAILY_LIMIT"); err != nil {
		return Config{}, Lists{}, err
	}
	if v := strings.TrimSpace(getenv("RISK_RATE_BURST")); v != "" {
		cfg.RateBurst, err = strconv.ParseInt(v, 10, 64)
		if err != nil || cfg.RateBurst <= 0 {
			return Config{}, Lists{}, fmt.Errorf("risk: RISK_RATE_BURST %q must be a positive integer", v)
		}
	}
	if v := strings.TrimSpace(getenv("RISK_RATE_PER_SEC")); v != "" {
		cfg.RatePerSec, err = strconv.ParseFloat(v, 64)
		if err != nil || cfg.RatePerSec <= 0 {
			return Config{}, Lists{}, fmt.Errorf("risk: RISK_RATE_PER_SEC %q must be positive", v)
		}
	}
	if (cfg.RateBurst > 0) != (cfg.RatePerSec > 0) {
		return Config{}, Lists{}, errors.New("risk: RISK_RATE_BURST and RISK_RATE_PER_SEC must be set together")
	}
	lists.Deny = splitList(getenv("RISK_DENY_LIST"))
	lists.Allow = splitList(getenv("RISK_ALLOW_LIST"))
	if err := validateLists(lists); err != nil {
		return Config{}, Lists{}, err
	}
	return cfg, lists, nil
}

// ErrListConflict 表示同一地址同时在黑白名单里。
var ErrListConflict = errors.New("risk: address in both allow and deny list")

// validateLists 拒绝黑白名单重叠。
//
// 重叠时行为取决于规则顺序（deny 在前则拒，allow 在前则放），
// 这是配置错误而不是策略选择，必须启动时报错。
func validateLists(l Lists) error {
	allow := newSet(l.Allow)
	for _, a := range l.Deny {
		if allow.has(a) {
			return fmt.Errorf("%w: %s", ErrListConflict, a)
		}
	}
	return nil
}

func parseOptionalBig(getenv func(string) string, name string) (*big.Int, error) {
	v := strings.TrimSpace(getenv(name))
	if v == "" {
		return nil, nil
	}
	n, ok := new(big.Int).SetString(v, 10)
	if !ok || n.Sign() <= 0 {
		return nil, fmt.Errorf("risk: %s %q must be a positive integer", name, v)
	}
	return n, nil
}

func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, strings.ToLower(p))
		}
	}
	return out
}

// ============================================================
// 内存实现（测试 / 单进程）
// ============================================================

// MemoryDailyStore 是进程内日累计。
type MemoryDailyStore struct {
	mu sync.Mutex
	m  map[string]*big.Int
}

// NewMemoryDailyStore 构造 MemoryDailyStore。
func NewMemoryDailyStore() *MemoryDailyStore {
	return &MemoryDailyStore{m: map[string]*big.Int{}}
}

// Add 实现 DailyStore。
func (s *MemoryDailyStore) Add(_ context.Context, key string, delta *big.Int, _ time.Duration) (*big.Int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.m[key]
	if !ok {
		cur = new(big.Int)
	}
	cur = new(big.Int).Add(cur, delta)
	s.m[key] = cur
	return new(big.Int).Set(cur), nil
}

// Get 实现 DailyStore。
func (s *MemoryDailyStore) Get(_ context.Context, key string) (*big.Int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.m[key]; ok {
		return new(big.Int).Set(v), nil
	}
	return new(big.Int), nil
}

// MemoryRateLimiter 是进程内令牌桶（per key）。
//
// 语义与 Redis 版一致：容量 burst，每秒补充 rate 个。
type MemoryRateLimiter struct {
	mu      sync.Mutex
	burst   float64
	rate    float64
	buckets map[string]*bucket
	now     func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// NewMemoryRateLimiter 构造进程内令牌桶。
func NewMemoryRateLimiter(burst int64, perSec float64) *MemoryRateLimiter {
	return &MemoryRateLimiter{
		burst:   float64(burst),
		rate:    perSec,
		buckets: map[string]*bucket{},
		now:     time.Now,
	}
}

// WithClock 替换时钟（测试用）。
func (l *MemoryRateLimiter) WithClock(now func() time.Time) *MemoryRateLimiter {
	l.now = now
	return l
}

// Allow 实现 RateLimiter。
func (l *MemoryRateLimiter) Allow(_ context.Context, key string, n int64) (bool, int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = minFloat(l.burst, b.tokens+elapsed*l.rate)
		b.last = now
	}
	if b.tokens < float64(n) {
		return false, int64(b.tokens), nil
	}
	b.tokens -= float64(n)
	return true, int64(b.tokens), nil
}

func minFloat(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
