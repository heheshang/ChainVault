//go:build integration

// 本文件是 T7.3 留痕与 Redis 实现的集成验收，跑在真实 PostgreSQL 与 Redis 上。
//
// 运行：
//
//	go test -tags integration ./internal/risk/ -run Integration -v
//
// DATABASE_URL / REDIS_URL 未设置时从仓库根 .env 读取；仍拿不到就 t.Skip。
package risk

import (
	"context"
	"math/big"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"
)

func itEnv(t *testing.T) (dsn, redisURL string) {
	t.Helper()
	dsn, redisURL = os.Getenv("DATABASE_URL"), os.Getenv("REDIS_URL")
	if dsn == "" || redisURL == "" {
		_ = godotenv.Load("../../.env")
		dsn, redisURL = os.Getenv("DATABASE_URL"), os.Getenv("REDIS_URL")
	}
	if dsn == "" || redisURL == "" {
		t.Skip("DATABASE_URL / REDIS_URL 未设置，跳过集成测试")
	}
	return dsn, redisURL
}

func itPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("连不上 PostgreSQL（%v），跳过", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("PostgreSQL 不可用（%v），跳过", err)
	}
	t.Cleanup(pool.Close)
	// 迁移没跑就跳过（与 store 集成测试同一约定）。
	if _, err := pool.Exec(ctx, `SELECT 1 FROM risk_events LIMIT 1`); err != nil {
		t.Skipf("risk_events 表不可用（先跑 make migrate）: %v", err)
	}
	return pool
}

func itRedis(t *testing.T, url string) *redis.Client {
	t.Helper()
	opt, err := ParseRedisURL(url)
	if err != nil {
		t.Skipf("bad REDIS_URL: %v", err)
	}
	c := redis.NewClient(opt)
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Ping(context.Background()).Err(); err != nil {
		t.Skipf("Redis 不可用（%v），跳过", err)
	}
	return c
}

// TestIntegrationRiskEventsRecordAndReview 验证：
//  1. 事件落库，参数可复原；
//  2. 人工复核只改复核列；
//  3. 原始判定字段不可改写（追加写触发器）。
func TestIntegrationRiskEventsRecordAndReview(t *testing.T) {
	dsn, _ := itEnv(t)
	pool := itPool(t, dsn)
	ctx := context.Background()
	rec := NewPostgresRecorder(pool)

	reqID := "it-risk-" + time.Now().Format("20060102150405.000000000")
	ev := Event{
		RequestID: reqID, Account: hotWallet, To: toA, Asset: "ETH",
		Amount: "123456789012345678901234567890", Allow: false,
		HitRule: "per_tx_limit", Reason: "single-tx limit: amount X > limit Y", At: time.Now().UTC(),
	}
	if err := rec.Record(ctx, ev); err != nil {
		t.Fatalf("record: %v", err)
	}

	// 重复 request_id 必须失败（UNIQUE），而不是静默覆盖。
	if err := rec.Record(ctx, ev); err == nil {
		t.Fatal("duplicate request_id insert should fail")
	}

	pending, err := rec.ListPending(ctx, 1000)
	if err != nil {
		t.Fatalf("list pending: %v", err)
	}
	found := false
	for _, p := range pending {
		if p.RequestID == reqID {
			found = true
			if p.Amount != ev.Amount || p.HitRule != ev.HitRule {
				t.Fatalf("event params not preserved: %+v", p)
			}
		}
	}
	if !found {
		t.Fatal("event not in pending list")
	}

	// 人工复核。
	if err := rec.ReviewEvent(ctx, reqID, ReviewApproved, "it: false positive"); err != nil {
		t.Fatalf("review: %v", err)
	}
	// 终态不可再改（WHERE review_state = 'pending'）。
	if err := rec.ReviewEvent(ctx, reqID, ReviewRejected, "again"); err == nil {
		t.Fatal("second review should fail")
	}

	// 追加写：改原始参数必须被触发器拒绝。
	var amount string
	if err := pool.QueryRow(ctx, `SELECT amount::text FROM risk_events WHERE request_id = $1`, reqID).Scan(&amount); err != nil {
		t.Fatal(err)
	}
	if amount != ev.Amount {
		t.Fatalf("amount = %s, want %s", amount, ev.Amount)
	}
	if _, err := pool.Exec(ctx, `UPDATE risk_events SET amount = 1 WHERE request_id = $1`, reqID); err == nil {
		t.Fatal("rewriting amount should be rejected by append-only trigger")
	}
	// 复核列本身可以改。
	if _, err := pool.Exec(ctx, `UPDATE risk_events SET review_note = 'note2' WHERE request_id = $1`, reqID); err != nil {
		t.Fatalf("updating review_note should be allowed: %v", err)
	}
}

// TestIntegrationRedisComponents 在真 Redis 上跑令牌桶与日累计。
func TestIntegrationRedisComponents(t *testing.T) {
	_, url := itEnv(t)
	client := itRedis(t, url)
	ctx := context.Background()
	suffix := time.Now().Format("150405.000000000")
	rateKey := "risk:rate:it-" + suffix
	dailyKey := "risk:daily:it-" + suffix

	l := NewRedisRateLimiter(client, 3, 0.001)
	for i := 0; i < 3; i++ {
		if ok, _, err := l.Allow(ctx, rateKey, 1); err != nil || !ok {
			t.Fatalf("request %d: ok=%v err=%v", i, ok, err)
		}
	}
	if ok, _, _ := l.Allow(ctx, rateKey, 1); ok {
		t.Fatal("4th request should be limited")
	}

	s := NewRedisDailyStore(client)
	huge := new(big.Int).Lsh(big.NewInt(1), 200)
	if _, err := s.Add(ctx, dailyKey, huge, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, err := s.Add(ctx, dailyKey, big.NewInt(7), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	want := new(big.Int).Add(huge, big.NewInt(7))
	if got.Cmp(want) != 0 {
		t.Fatalf("daily = %s, want %s", got, want)
	}
	client.Del(ctx, rateKey, dailyKey)
}
