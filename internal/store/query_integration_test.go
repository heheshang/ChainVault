//go:build integration

// 本文件是 T6.4 查询 SQL 的集成验收：真实 PostgreSQL 上验证执行计划。
//
// 运行：
//
//	go test -tags integration ./internal/store/ -run IntegrationQuery -v
//
// DATABASE_URL 未设置时尝试从仓库根的 .env 读取；仍拿不到就 t.Skip。
package store

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"github.com/kiven/chain/vault/internal/chain"
)

func itStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		_ = godotenv.Load("../../.env")
		dsn = os.Getenv("DATABASE_URL")
	}
	if dsn == "" {
		t.Skip("DATABASE_URL 未设置，跳过 store 集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := New(ctx, dsn)
	if err != nil {
		t.Skipf("连不上 PostgreSQL（%v），跳过集成测试", err)
	}
	t.Cleanup(st.Close)
	if _, err := st.CountTransfers(ctx); err != nil {
		t.Skipf("transfers 表不可用（%v），先跑 make migrate", err)
	}
	return st
}

// seedTransfers 清空索引表并写入 n 条转账（相邻两行时间戳相同）。
func seedTransfers(t *testing.T, st *Store, n int) {
	t.Helper()
	ctx := context.Background()
	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	blocks := make([]chain.Block, 0, n)
	byBlock := map[uint64][]chain.Transfer{}
	for i := 0; i < n; i++ {
		blockNum := uint64(i)
		ts := base.Add(time.Duration(i/2) * time.Minute)
		blocks = append(blocks, chain.Block{
			Number:     blockNum,
			Hash:       chain.Hash(fmt.Sprintf("0x%064x", i+1)),
			ParentHash: chain.Hash(fmt.Sprintf("0x%064x", i)),
			Time:       ts,
		})
		value, ok := new(big.Int).SetString(fmt.Sprintf("%d", 100+i), 10)
		if !ok {
			t.Fatalf("bad amount")
		}
		byBlock[blockNum] = []chain.Transfer{{
			From:     chain.NormalizeAddress("0xaaaa000000000000000000000000000000000001"),
			To:       chain.NormalizeAddress("0xbbbb000000000000000000000000000000000002"),
			Token:    chain.NormalizeAddress("0xcccc000000000000000000000000000000000003"),
			Amount:   value,
			TxHash:   chain.Hash(fmt.Sprintf("0x%064x", 1000+i)),
			Block:    blockNum,
			LogIndex: 0,
		}}
	}

	if err := st.ApplyBatch(ctx, Batch{
		Blocks:         blocks,
		Transfers:      byBlock,
		ScannedBlock:   uint64(n - 1),
		ConfirmedBlock: uint64(n - 1),
	}); err != nil {
		t.Fatalf("apply batch: %v", err)
	}
}

// explain 执行 EXPLAIN 并返回计划文本。
func explain(t *testing.T, st *Store, f TransferFilter) string {
	t.Helper()
	sql, args, err := buildTransferQuery(f)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	rows, err := st.Pool().Query(context.Background(), "EXPLAIN "+sql, args...)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan: %v", err)
		}
		plan.WriteString(line)
		plan.WriteString("\n")
	}
	return plan.String()
}

// TestIntegrationQuery_AddressRangeUsesIndex 验证「按地址 + 区间 + 游标」
// 的查询走索引而不是全表扫描（蓝图 T6.4 与 T6.1 的同一类验收）。
func TestIntegrationQuery_AddressRangeUsesIndex(t *testing.T) {
	st := itStore(t)
	seedTransfers(t, st, 50)

	from, to := uint64(0), uint64(49)
	plan := explain(t, st, TransferFilter{
		Address:   chain.NormalizeAddress("0xaaaa000000000000000000000000000000000001"),
		FromBlock: &from,
		ToBlock:   &to,
		Limit:     50,
	})
	t.Logf("按地址 + 区间:\n%s", plan)
	if strings.Contains(plan, "Seq Scan") {
		t.Fatalf("按地址 + 区间查询出现了全表扫描:\n%s", plan)
	}
}

// TestIntegrationQuery_CursorPageUsesIndex 验证翻到很深的页（游标）仍然走索引，
// 且代价不随页深增长 —— 这正是 keyset 分页相对 OFFSET 的核心优势。
func TestIntegrationQuery_CursorPageUsesIndex(t *testing.T) {
	st := itStore(t)
	seedTransfers(t, st, 500)

	// 先取中间一页，用它的最后一行构造一个「深游标」。
	first, err := st.QueryTransfers(context.Background(), TransferFilter{Limit: 200})
	if err != nil || len(first) != 200 {
		t.Fatalf("first page: n=%d err=%v", len(first), err)
	}
	last := first[len(first)-1]
	plan := explain(t, st, TransferFilter{
		Before: &TransferKey{TS: last.TS, TxHash: last.TxHash, LogIndex: last.LogIndex},
		Limit:  50,
	})
	t.Logf("深游标页:\n%s", plan)
	if strings.Contains(plan, "Seq Scan") {
		t.Fatalf("游标分页出现了全表扫描:\n%s", plan)
	}
	if strings.Contains(plan, "Sort") {
		t.Fatalf("游标分页不应再排序（索引顺序即输出顺序）:\n%s", plan)
	}
}
