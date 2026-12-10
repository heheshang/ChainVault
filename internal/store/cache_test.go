// 本文件验证 T9.2 的查询缓存：命中、失效、单飞、LRU 淘汰、Redis 共享层。
package store

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/kiven/chain/vault/internal/chain"
)

func sampleRows(n int) []TransferRow {
	rows := make([]TransferRow, 0, n)
	for i := 0; i < n; i++ {
		rows = append(rows, TransferRow{
			TxHash:      "0xabc",
			LogIndex:    int32(i),
			BlockNumber: uint64(100 + i),
			From:        chain.NormalizeAddress("0x1111111111111111111111111111111111111111"),
			To:          chain.NormalizeAddress("0x2222222222222222222222222222222222222222"),
			Token:       chain.NormalizeAddress("0x3333333333333333333333333333333333333333"),
			Value:       bigIntOf(i),
			TS:          time.Unix(1700000000+int64(i), 0).UTC(),
		})
	}
	return rows
}

// TestCacheHitAvoidsLoader 验证第二次查询不再调用 loader。
func TestCacheHitAvoidsLoader(t *testing.T) {
	c := NewQueryCache(CacheConfig{TTL: time.Minute})
	ctx := context.Background()
	var calls atomic.Int32
	loader := func(context.Context) ([]TransferRow, error) {
		calls.Add(1)
		return sampleRows(3), nil
	}

	for i := 0; i < 5; i++ {
		if _, err := c.Get(ctx, "k", loader); err != nil {
			t.Fatal(err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("loader calls = %d, want 1", got)
	}
	hits, misses := c.Stats()
	if hits != 4 || misses != 1 {
		t.Fatalf("hits/misses = %d/%d, want 4/1", hits, misses)
	}
}

// TestCacheDoesNotCacheErrors 验证错误不会被缓存。
func TestCacheDoesNotCacheErrors(t *testing.T) {
	c := NewQueryCache(CacheConfig{TTL: time.Minute})
	ctx := context.Background()
	boom := errors.New("boom")
	var calls atomic.Int32
	loader := func(context.Context) ([]TransferRow, error) {
		if calls.Add(1) == 1 {
			return nil, boom
		}
		return sampleRows(1), nil
	}

	if _, err := c.Get(ctx, "k", loader); !errors.Is(err, boom) {
		t.Fatalf("first err = %v, want boom", err)
	}
	rows, err := c.Get(ctx, "k", loader)
	if err != nil {
		t.Fatalf("second call should retry: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	if calls.Load() != 2 {
		t.Fatalf("loader calls = %d, want 2 (error must not be cached)", calls.Load())
	}
}

// TestCacheInvalidate 验证删除后下一次重新查库。
func TestCacheInvalidate(t *testing.T) {
	c := NewQueryCache(CacheConfig{TTL: time.Minute})
	ctx := context.Background()
	var calls atomic.Int32
	loader := func(context.Context) ([]TransferRow, error) {
		calls.Add(1)
		return sampleRows(1), nil
	}
	_, _ = c.Get(ctx, "k", loader)
	c.Invalidate(ctx, "k")
	_, _ = c.Get(ctx, "k", loader)
	if calls.Load() != 2 {
		t.Fatalf("loader calls = %d, want 2 after invalidate", calls.Load())
	}
}

// TestCacheSingleFlight 验证并发 miss 只查一次库（缓存击穿防护）。
func TestCacheSingleFlight(t *testing.T) {
	c := NewQueryCache(CacheConfig{TTL: time.Minute})
	ctx := context.Background()
	var calls atomic.Int32
	release := make(chan struct{})
	loader := func(context.Context) ([]TransferRow, error) {
		calls.Add(1)
		<-release // 卡住，让所有 goroutine 都进入等待
		return sampleRows(2), nil
	}

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.Get(ctx, "same", loader); err != nil {
				t.Error(err)
			}
		}()
	}
	// 给 goroutine 时间全部进入单飞等待，再放行。
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("loader calls = %d, want 1 (singleflight)", got)
	}
}

// TestCacheLRUEviction 验证容量上限生效，最久未用的先被淘汰。
func TestCacheLRUEviction(t *testing.T) {
	c := NewQueryCache(CacheConfig{TTL: time.Minute, MaxEntries: 2})
	ctx := context.Background()
	loader := func(context.Context) ([]TransferRow, error) { return sampleRows(1), nil }

	_, _ = c.Get(ctx, "a", loader)
	_, _ = c.Get(ctx, "b", loader)
	// a 被访问 → b 成为最久未用
	c.mu.Lock()
	c.lru.moveToFront(c.idx["a"])
	c.mu.Unlock()
	_, _ = c.Get(ctx, "c", loader) // 淘汰 b

	c.mu.Lock()
	_, hasA := c.idx["a"]
	_, hasB := c.idx["b"]
	_, hasC := c.idx["c"]
	c.mu.Unlock()
	if !hasA || hasB || !hasC {
		t.Fatalf("LRU eviction wrong: a=%v b=%v c=%v (want a,c kept)", hasA, hasB, hasC)
	}
}

// TestCacheRedisSharedLayer 验证 Redis 层能在本地缓存清空后继续命中。
func TestCacheRedisSharedLayer(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()

	ctx := context.Background()
	var calls atomic.Int32
	loader := func(context.Context) ([]TransferRow, error) {
		calls.Add(1)
		return sampleRows(4), nil
	}

	// 第一个客户端：miss → 查库 → 写内存+Redis。
	c1 := NewQueryCache(CacheConfig{TTL: time.Minute, Redis: rdb})
	rows1, err := c1.Get(ctx, "k", loader)
	if err != nil {
		t.Fatal(err)
	}

	// 第二个客户端（模拟另一个进程/副本）：内存是空的，但 Redis 有。
	c2 := NewQueryCache(CacheConfig{TTL: time.Minute, Redis: rdb})
	rows2, err := c2.Get(ctx, "k", loader)
	if err != nil {
		t.Fatal(err)
	}

	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want 1 (second client should hit Redis)", calls.Load())
	}
	if len(rows2) != len(rows1) {
		t.Fatalf("rows from redis = %d, want %d", len(rows2), len(rows1))
	}
	// 金额必须精确往返（不能变 float）。
	for i := range rows1 {
		if rows1[i].Value.Cmp(rows2[i].Value) != 0 {
			t.Fatalf("row %d value = %s, want %s", i, rows2[i].Value, rows1[i].Value)
		}
		if rows1[i].TS != rows2[i].TS {
			t.Fatalf("row %d ts = %v, want %v", i, rows2[i].TS, rows1[i].TS)
		}
	}
}

// TestCacheKeyStable 验证同一个 filter 得到同一个 key，不同 filter 不同。
func TestCacheKeyStable(t *testing.T) {
	from := uint64(10)
	f1 := TransferFilter{Address: chain.NormalizeAddress("0x1111111111111111111111111111111111111111"), FromBlock: &from, Limit: 50}
	f2 := TransferFilter{Address: chain.NormalizeAddress("0x1111111111111111111111111111111111111111"), FromBlock: &from, Limit: 50}
	k1, err := cachedQuery(f1)
	if err != nil {
		t.Fatal(err)
	}
	k2, _ := cachedQuery(f2)
	if k1 != k2 {
		t.Fatalf("same filter gave different keys:\n%s\n%s", k1, k2)
	}
	f2.Limit = 10
	k3, _ := cachedQuery(f2)
	if k1 == k3 {
		t.Fatal("different limit must give different key")
	}
}

// TestNilCacheFallsThrough 验证 nil 缓存直接走 loader。
func TestNilCacheFallsThrough(t *testing.T) {
	var c *QueryCache
	called := false
	_, err := c.Get(context.Background(), "k", func(context.Context) ([]TransferRow, error) {
		called = true
		return nil, nil
	})
	if err != nil || !called {
		t.Fatalf("nil cache should fall through: called=%v err=%v", called, err)
	}
}

// bigIntOf 生成一个 big.Int。
func bigIntOf(i int) *big.Int { return new(big.Int).SetInt64(int64(i)) }
