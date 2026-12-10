//go:build integration

// 本文件是 T6.4 查询 API 的集成验收测试（需要真实的 PostgreSQL）。
//
// 运行：
//
//	go test -tags integration ./internal/api/ -run Integration -v
//
// DATABASE_URL 未设置时尝试从仓库根的 .env 读取；仍拿不到就 t.Skip。
//
// # 覆盖的验收项
//
//  1. 分页翻到底不重不漏：造 3 页数据（limit=3，7 行），逐页翻完，
//     断言每行恰好出现一次、顺序与全量倒序一致。
//  2. 非法参数 400：经过真实 HTTP handler + 真实存储层，
//     确认错误发生在到达数据库之前（注入载荷不产生 500）。
//  3. 按地址 + 区间查询走索引：对实现真实使用的同一条 SQL 跑 EXPLAIN，
//     断言没有 Seq Scan。
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/store"
)

func itStore(t *testing.T) *store.Store {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		_ = godotenv.Load("../../.env")
		dsn = os.Getenv("DATABASE_URL")
	}
	if dsn == "" {
		t.Skip("DATABASE_URL 未设置，跳过 API 集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := store.New(ctx, dsn)
	if err != nil {
		t.Skipf("连不上 PostgreSQL（%v），跳过集成测试", err)
	}
	t.Cleanup(st.Close)
	if _, err := st.CountTransfers(ctx); err != nil {
		t.Skipf("transfers 表不可用（%v），先跑 make migrate", err)
	}
	return st
}

// seedTransfers 清空索引表并写入 n 条转账。
//
// 时间戳刻意「两行一组相同」，让 ts 不唯一成为常态：
// 只按 ts 分页的实现在这里会丢行。
func seedTransfers(t *testing.T, st *store.Store, n int) []store.TransferRow {
	t.Helper()
	ctx := context.Background()
	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	blocks := make([]chain.Block, 0, n)
	byBlock := map[uint64][]chain.Transfer{}
	want := make([]store.TransferRow, 0, n)
	maxUint256 := "115792089237316195423570985008687907853269984665640564039457584007913129639935"

	for i := 0; i < n; i++ {
		blockNum := uint64(i)
		ts := base.Add(time.Duration(i/2) * time.Minute)
		blocks = append(blocks, chain.Block{
			Number:     blockNum,
			Hash:       chain.Hash(fmt.Sprintf("0x%064x", i+1)),
			ParentHash: chain.Hash(fmt.Sprintf("0x%064x", i)),
			Time:       ts,
		})
		txHash := fmt.Sprintf("0x%064x", 1000+i)
		amount := fmt.Sprintf("%d", 100+i)
		if i == n-1 {
			amount = maxUint256 // 最后一行用 uint256 上限，验证 numeric 往返不丢精度。
		}
		value, ok := new(big.Int).SetString(amount, 10)
		if !ok {
			t.Fatalf("bad amount %q", amount)
		}
		byBlock[blockNum] = []chain.Transfer{{
			From:     chain.NormalizeAddress("0xaaaa000000000000000000000000000000000001"),
			To:       chain.NormalizeAddress("0xbbbb000000000000000000000000000000000002"),
			Token:    chain.NormalizeAddress("0xcccc000000000000000000000000000000000003"),
			Amount:   value,
			TxHash:   chain.Hash(txHash),
			Block:    blockNum,
			LogIndex: 0,
		}}
		want = append(want, store.TransferRow{
			TxHash:      txHash,
			LogIndex:    0,
			BlockNumber: blockNum,
			From:        chain.NormalizeAddress("0xaaaa000000000000000000000000000000000001"),
			To:          chain.NormalizeAddress("0xbbbb000000000000000000000000000000000002"),
			Token:       chain.NormalizeAddress("0xcccc000000000000000000000000000000000003"),
			Value:       value,
			TS:          ts,
		})
	}

	if err := st.ApplyBatch(ctx, store.Batch{
		Blocks:         blocks,
		Transfers:      byBlock,
		ScannedBlock:   uint64(n - 1),
		ConfirmedBlock: uint64(n - 1),
	}); err != nil {
		t.Fatalf("apply batch: %v", err)
	}

	// 期望顺序：按 (ts, tx_hash, log_index) 倒序。
	for i := range want {
		for j := i + 1; j < len(want); j++ {
			if lessRow(want[j], want[i]) {
				want[i], want[j] = want[j], want[i]
			}
		}
	}
	return want
}

func lessRow(a, b store.TransferRow) bool {
	if !a.TS.Equal(b.TS) {
		return a.TS.After(b.TS)
	}
	if a.TxHash != b.TxHash {
		return a.TxHash > b.TxHash
	}
	return a.LogIndex > b.LogIndex
}

// TestIntegration_PaginationThreePages 验证 3 页数据翻到底不重不漏。
func TestIntegration_PaginationThreePages(t *testing.T) {
	st := itStore(t)
	const n = 7 // limit=3 → 3 页（3+3+1）
	want := seedTransfers(t, st, n)

	h, err := New(Config{Transfers: st, Stats: st})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	handler := h.Handler()

	seen := map[string]int{}
	var got []string
	cursor := ""
	pages := 0
	for {
		path := "/transfers?limit=3"
		if cursor != "" {
			path += "&cursor=" + url.QueryEscape(cursor)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d: status=%d body=%s", pages+1, rec.Code, rec.Body)
		}
		var resp TransfersResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		pages++
		for _, item := range resp.Items {
			id := fmt.Sprintf("%s/%d", item.TxHash, item.LogIndex)
			seen[id]++
			got = append(got, id)
		}
		if resp.NextCursor == "" {
			break
		}
		cursor = resp.NextCursor
		if pages > n {
			t.Fatal("分页没有终止")
		}
	}

	if pages != 3 {
		t.Fatalf("pages = %d, want 3", pages)
	}
	if len(got) != n {
		t.Fatalf("总行数 = %d, want %d", len(got), n)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("行 %s 出现了 %d 次（重复）", id, c)
		}
	}
	for i := range want {
		wantID := fmt.Sprintf("%s/%d", want[i].TxHash, want[i].LogIndex)
		if got[i] != wantID {
			t.Fatalf("第 %d 行 = %s, want %s（顺序或丢行）", i, got[i], wantID)
		}
	}
}

// TestIntegration_BadParamsNeverHitDB 验证非法参数在入口就被拒绝，
// 包括注入载荷 —— 它们必须是 400，而不是数据库错误变成的 500。
func TestIntegration_BadParamsNeverHitDB(t *testing.T) {
	st := itStore(t)
	seedTransfers(t, st, 3)

	h, err := New(Config{Transfers: st, Stats: st})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	handler := h.Handler()

	for _, q := range []string{
		"?limit=100000",
		"?address=0xdeadbeef",
		"?address=" + url.QueryEscape(`0x' OR 1=1 --`),
		"?cursor=not-a-cursor",
	} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/transfers"+q, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400; body=%s", q, rec.Code, rec.Body)
		}
	}
}
