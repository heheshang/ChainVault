//go:build integration

// 本文件是 T6.3（重组处理与双游标）的集成验收测试，跑在真实 PostgreSQL 上。
//
// 运行方式：
//
//	go test -tags integration ./internal/indexer/ -run Integration_Reorg -v
//
// 为什么不依赖 dev 链的 debug_setHead：
// 重组是「节点给我们一段与库里不同的链」这件事，用 fakeSource.fork 能精确、
// 可重复地造出它（同一个分叉点、同样的深度），而 debug_setHead 依赖节点版本、
// 出块节奏和外部状态，恰好是这类测试最不需要的不确定性。
// 真正需要真节点的是 E2E（参数与解码），那部分见 e2e_integration_test.go。
// 这里要验证的是【存储侧】的语义：回滚事务与游标倒退在真 PG 上确实成立。
package indexer

import (
	"context"
	"errors"
	"testing"

	"github.com/kiven/chain/vault/internal/store"
)

// TestIntegration_ReorgRollbackOnPG 在真 PG 上验证：
//
//  1. 重组被检测到后，回滚按 block_number 删净数据（blocks / transfers）；
//  2. 游标（含 confirmed_block）在同一个事务里退回去；
//  3. 重扫之后库与链逐块一致，且没有重复行。
func TestIntegration_ReorgRollbackOnPG(t *testing.T) {
	dsn := itDSN(t)
	st := openStore(t, dsn)
	ctx := context.Background()

	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	const head = 1500
	src, _ := deterministicChain(head)
	sc := New(src, st, Config{
		BatchSize: 500, ChunkSize: 100, Concurrency: 2,
		ConfirmedLag: 20, MaxRollbackDepth: 1000,
	})

	if err := sc.Run(ctx); err != nil {
		t.Fatalf("首次 run: %v", err)
	}
	before, err := st.LoadCursor(ctx, store.DefaultShard)
	if err != nil {
		t.Fatalf("load cursor: %v", err)
	}
	if before.ScannedBlock != head {
		t.Fatalf("游标 = %d, 期望 %d", before.ScannedBlock, head)
	}

	// 链在 1100 处重组。
	src.fork(1100, 77)

	if err := sc.Run(ctx); err != nil {
		t.Fatalf("重组后 run: %v", err)
	}

	// 库与链逐块一致：每个高度都必须存在，且哈希等于当前链上的哈希。
	for n := uint64(0); n <= head; n++ {
		got, ok, err := st.BlockHash(ctx, n)
		if err != nil {
			t.Fatalf("block hash %d: %v", n, err)
		}
		if !ok {
			t.Fatalf("库里缺少区块 %d", n)
		}
		want := src.blockAt(n).Hash.Normalized()
		if got.Normalized() != want {
			t.Fatalf("区块 %d 哈希 = %s, 链上是 %s", n, got, want)
		}
	}

	blocks, err := st.CountBlocks(ctx)
	if err != nil {
		t.Fatalf("count blocks: %v", err)
	}
	if blocks != int64(head)+1 {
		t.Fatalf("blocks = %d, 期望 %d（多出来的都是孤块）", blocks, head+1)
	}
	transfers, err := st.CountTransfers(ctx)
	if err != nil {
		t.Fatalf("count transfers: %v", err)
	}
	if transfers != int64(head)+1 {
		t.Fatalf("transfers = %d, 期望 %d", transfers, head+1)
	}
	if dup, err := st.DuplicateKeyCount(ctx); err != nil || dup != 0 {
		t.Fatalf("重复组数 = %d err=%v", dup, err)
	}

	after, err := st.LoadCursor(ctx, store.DefaultShard)
	if err != nil {
		t.Fatalf("load cursor: %v", err)
	}
	if after.ScannedBlock != head || after.ConfirmedBlock != head-20 {
		t.Fatalf("游标 = scanned %d confirmed %d, 期望 %d/%d",
			after.ScannedBlock, after.ConfirmedBlock, head, head-20)
	}

	if sc.Stats().Reorgs != 1 {
		t.Fatalf("Reorgs = %d, 期望 1", sc.Stats().Reorgs)
	}
}

// TestIntegration_RollbackToIsAtomic 直接验证 store.RollbackTo 的事务语义：
// 中途失败时 blocks / transfers / 游标三者一个都不能变。
func TestIntegration_RollbackToIsAtomic(t *testing.T) {
	dsn := itDSN(t)
	st := openStore(t, dsn)
	ctx := context.Background()

	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	const head = 500
	src, _ := deterministicChain(head)
	sc := New(src, st, Config{BatchSize: 600, ChunkSize: 100, Concurrency: 2, MaxRollbackDepth: 1000})
	if err := sc.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}

	// 回滚到一个不存在的分片：必须在事务内失败，且不留痕迹。
	blocksBefore, _ := st.CountBlocks(ctx)
	transfersBefore, _ := st.CountTransfers(ctx)
	cursorBefore, _ := st.LoadCursor(ctx, store.DefaultShard)

	if _, err := st.RollbackTo(ctx, "no-such-shard", 100); !errors.Is(err, store.ErrCursorNotInitialized) {
		t.Fatalf("期望 ErrCursorNotInitialized, 实际 %v", err)
	}

	blocksAfter, _ := st.CountBlocks(ctx)
	transfersAfter, _ := st.CountTransfers(ctx)
	cursorAfter, _ := st.LoadCursor(ctx, store.DefaultShard)
	if blocksAfter != blocksBefore || transfersAfter != transfersBefore {
		t.Fatalf("失败的回滚删了数据: blocks %d->%d transfers %d->%d",
			blocksBefore, blocksAfter, transfersBefore, transfersAfter)
	}
	if cursorAfter.ScannedBlock != cursorBefore.ScannedBlock {
		t.Fatalf("失败的回滚动了游标: %d -> %d", cursorBefore.ScannedBlock, cursorAfter.ScannedBlock)
	}

	// 正常回滚：数据按 block_number 删净，游标退回。
	res, err := st.RollbackTo(ctx, store.DefaultShard, 200)
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if res.Blocks != 300 || res.Transfers != 300 {
		t.Fatalf("回滚条数 = blocks %d transfers %d, 期望 300/300", res.Blocks, res.Transfers)
	}
	if res.Scanned != 200 {
		t.Fatalf("回滚后游标 = %d, 期望 200", res.Scanned)
	}
	if n, _ := st.CountBlocks(ctx); n != 201 {
		t.Fatalf("回滚后 blocks = %d, 期望 201", n)
	}
}
