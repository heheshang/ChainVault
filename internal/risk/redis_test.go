package risk

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestRedis 起一个内存 Redis（miniredis 支持 EVAL，脚本行为与真实 Redis 一致）。
func newTestRedis(t *testing.T) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestRedisRateLimiter 验证 Lua 令牌桶：容量内的请求通过，超出的被拒，时间流逝后恢复。
func TestRedisRateLimiter(t *testing.T) {
	ctx := context.Background()
	client := newTestRedis(t)
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	l := NewRedisRateLimiter(client, 3, 1)
	l.now = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		ok, remaining, err := l.Allow(ctx, "k", 1)
		if err != nil || !ok {
			t.Fatalf("request %d: ok=%v rem=%d err=%v", i, ok, remaining, err)
		}
	}
	if ok, _, err := l.Allow(ctx, "k", 1); err != nil || ok {
		t.Fatalf("4th request: ok=%v err=%v, want rejected", ok, err)
	}
	// 两个桶互不影响。
	if ok, _, err := l.Allow(ctx, "other", 1); err != nil || !ok {
		t.Fatalf("other key should have its own bucket: ok=%v err=%v", ok, err)
	}
	// 1 秒后补充 1 个。
	now = now.Add(time.Second)
	if ok, _, err := l.Allow(ctx, "k", 1); err != nil || !ok {
		t.Fatalf("after refill: ok=%v err=%v", ok, err)
	}
}

// TestRedisDailyStoreBigInt 验证日累计是任意精度：超过 int64 的金额也必须精确。
func TestRedisDailyStoreBigInt(t *testing.T) {
	ctx := context.Background()
	client := newTestRedis(t)
	s := NewRedisDailyStore(client)

	huge, _ := new(big.Int).SetString("115792089237316195423570985008687907853269984665640564039457584007913129639935", 10) // 2^256-1
	one := big.NewInt(1)

	if _, err := s.Add(ctx, "d", huge, time.Hour); err != nil {
		t.Fatal(err)
	}
	got, err := s.Add(ctx, "d", one, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	want := new(big.Int).Add(huge, one)
	if got.Cmp(want) != 0 {
		t.Fatalf("got %s, want %s", got, want)
	}
	// 读回一致。
	read, err := s.Get(ctx, "d")
	if err != nil {
		t.Fatal(err)
	}
	if read.Cmp(want) != 0 {
		t.Fatalf("read %s, want %s", read, want)
	}
	// 不存在的键 = 0。
	zero, err := s.Get(ctx, "missing")
	if err != nil || zero.Sign() != 0 {
		t.Fatalf("missing key: %v %v", zero, err)
	}
}

// TestRedisGateEndToEnd 把 Redis 频控接进闸门跑一遍。
func TestRedisGateEndToEnd(t *testing.T) {
	ctx := context.Background()
	client := newTestRedis(t)
	st := &State{
		Daily:   NewRedisDailyStore(client),
		Limiter: NewRedisRateLimiter(client, 2, 1),
		Now:     time.Now,
	}
	g := NewGate(Config{PerTxLimit: bi(100), DailyLimit: bi(1000), RateBurst: 2, RatePerSec: 1},
		Lists{}, &MemoryRecorder{}, nil)
	ctx = WithState(ctx, st)

	// 前两笔消耗完 2 个频控令牌（日累计 160 未超 1000）。
	d1, _ := g.Check(ctx, &Request{Account: hotWallet, To: toA, Amount: bi(80), Asset: "ETH", RequestID: "r1"})
	if !d1.Allow {
		t.Fatalf("r1: %s", d1)
	}
	d2, _ := g.Check(ctx, &Request{Account: hotWallet, To: toA, Amount: bi(80), Asset: "ETH", RequestID: "r2"})
	if !d2.Allow {
		t.Fatalf("r2: %s", d2)
	}
	// 第三笔：频控已耗尽。
	d3, _ := g.Check(ctx, &Request{Account: hotWallet, To: toA, Amount: bi(1), Asset: "ETH", RequestID: "r3"})
	if d3.Allow || d3.HitRule != "rate_limit" {
		t.Fatalf("r3: want rate_limit, got %s", d3)
	}
}
