//go:build integration

// 本文件是 T8.3 的 PostgreSQL 集成测试（需要 DATABASE_URL）。
//
// 验证三件事：
//  1. 多 worker 并发认领同一批行不重复（SKIP LOCKED + 租约）；
//  2. 租约过期后可被接手（worker 崩溃场景）；
//  3. 幂等入队：同一 idempotency_key 重复入队只留一行。
package alert

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func itPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		_ = godotenv.Load("../../.env")
		dsn = os.Getenv("DATABASE_URL")
	}
	if dsn == "" {
		t.Skip("DATABASE_URL 未设置，跳过 outbox 集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("连不上 PostgreSQL（%v），跳过集成测试", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `SELECT 1 FROM outbox LIMIT 1`); err != nil {
		t.Skipf("outbox 表不可用（%v），先跑 make migrate", err)
	}
	return pool
}

// seed 在事务里写入 n 条待发消息。
func seed(t *testing.T, pool *pgxpool.Pool, n int, prefix string) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), i)
		if _, err := pool.Exec(ctx, `
			INSERT INTO outbox (aggregate_id, kind, idempotency_key, payload, status, next_attempt_at)
			VALUES ($1, 'alert', $2, '{"x":1}'::jsonb, 'pending', now())`, prefix, key); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
}

// TestPgOutboxClaimNoDuplicates 是「多 worker 并发消费无重复」的验收。
func TestPgOutboxClaimNoDuplicates(t *testing.T) {
	pool := itPool(t)
	ctx := context.Background()
	const total = 200
	seed(t, pool, total, "it-claim")

	ob := NewPgOutbox(pool)
	var (
		mu   sync.Mutex
		seen = map[int64]int{}
		wg   sync.WaitGroup
	)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				msgs, err := ob.Claim(ctx, fmt.Sprintf("w-%d", w), 10, time.Minute)
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				if len(msgs) == 0 {
					return
				}
				mu.Lock()
				for _, m := range msgs {
					seen[m.ID]++
				}
				mu.Unlock()
				time.Sleep(time.Millisecond) // 留出竞争窗口
			}
		}(w)
	}
	wg.Wait()

	dups := 0
	for id, n := range seen {
		if n > 1 {
			dups++
			t.Logf("row %d claimed %d times", id, n)
		}
	}
	if dups != 0 {
		t.Fatalf("%d rows claimed more than once", dups)
	}
}

// TestPgOutboxLeaseExpiryAllowsTakeover 验证租约过期后可被接手。
func TestPgOutboxLeaseExpiryAllowsTakeover(t *testing.T) {
	pool := itPool(t)
	ctx := context.Background()
	seed(t, pool, 1, "it-lease")

	ob := NewPgOutbox(pool)
	first, err := ob.Claim(ctx, "crashed-worker", 1, 100*time.Millisecond)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim: %v %v", first, err)
	}
	// 租约未过期：拿不到。
	if again, _ := ob.Claim(ctx, "other", 1, time.Minute); len(again) != 0 {
		t.Fatalf("claimed during lease: %+v", again)
	}
	time.Sleep(200 * time.Millisecond)
	// 租约过期：可以接手（worker 崩溃后的正常路径）。
	taken, err := ob.Claim(ctx, "other", 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(taken) != 1 || taken[0].ID != first[0].ID {
		t.Fatalf("takeover = %+v, want row %d", taken, first[0].ID)
	}
	if taken[0].Attempts != first[0].Attempts+1 {
		t.Fatalf("attempts = %d, want %d (claim increments)", taken[0].Attempts, first[0].Attempts+1)
	}
	_ = ob.MarkSent(ctx, taken[0].ID)
}

// TestPgOutboxEnqueueIdempotent 验证同一幂等键只入队一次。
func TestPgOutboxEnqueueIdempotent(t *testing.T) {
	pool := itPool(t)
	ctx := context.Background()
	key := fmt.Sprintf("it-idem-%d", time.Now().UnixNano())

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for i := 0; i < 3; i++ {
		if err := Enqueue(ctx, tx, "alert", "agg", key, []byte(`{"x":1}`)); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE idempotency_key = $1`, key).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}
