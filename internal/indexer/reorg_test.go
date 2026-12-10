package indexer

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/kiven/chain/vault/internal/store"
)

// assertStoreMatchesChain 断言库里的 blocks 与当前链完全一致（逐高度比哈希）。
//
// 这是 T6.3 验收「最终数据与链一致」的直接测量方式：
// 只看游标到没到链头是不够的 —— 游标可以指向一个已被替换掉的块。
func assertStoreMatchesChain(t *testing.T, src *fakeSource, dst *memStore, head uint64) {
	t.Helper()
	dst.mu.Lock()
	defer dst.mu.Unlock()

	for n := uint64(0); n <= head; n++ {
		blk, ok := dst.blockSet[n]
		if !ok {
			t.Fatalf("库里缺少区块 %d", n)
		}
		want := src.applyFork(src.makeBlock(n))
		if blk.Hash.Normalized() != want.Hash.Normalized() {
			t.Fatalf("区块 %d 哈希 = %s, 链上是 %s（库与链不一致）",
				n, blk.Hash, want.Hash)
		}
	}
	if extra := len(dst.blockSet); uint64(extra) != head+1 {
		t.Fatalf("库里区块数 = %d, 期望 %d（多出来的都是孤块）", extra, head+1)
	}
}

// logBuffer 是扫描器的日志出口，测试用它断言重组日志的字段。
func logBuffer() (*bytes.Buffer, *slog.Logger) {
	var buf bytes.Buffer
	return &buf, slog.New(slog.NewTextHandler(&buf, nil))
}

// ------------------------------------------------------------
// 验收 1：造一次重组 → 自动回滚重扫 → 最终数据与链一致
// ------------------------------------------------------------

// TestReorg_RollsBackAndRescans 在链上制造一次分叉，验证扫描器：
//
//  1. 检测到游标所指的块已不在当前链上；
//  2. 回滚到分叉点（删掉分叉点之上的数据，游标退回）；
//  3. 从分叉点之后重扫，最终库与链逐块一致。
func TestReorg_RollsBackAndRescans(t *testing.T) {
	const head = 2000
	src := newFakeSource(head)
	for n := uint64(0); n <= head; n++ {
		addTransferOn(src, n, 0, int64(n)+1)
	}
	dst := newMemStore()
	logs, logger := logBuffer()
	sc := New(src, dst, Config{
		BatchSize: 500, ChunkSize: 100, Concurrency: 2, Logger: logger,
		MaxRollbackDepth: 1000,
	})

	// 先把 0..2000 扫完。
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("首次 run: %v", err)
	}
	assertStoreMatchesChain(t, src, dst, head)

	// 链在 1500 处重组：1500 及以上的块全部换成另一套哈希。
	// 这是 _ 重组的最坏形态：分叉点之上的每一块都变了。
	src.fork(1500, 42)

	// 再跑：必须自动回滚到 1499 并从 1500 重扫到链头。
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("重组后 run: %v", err)
	}

	assertStoreMatchesChain(t, src, dst, head)

	_, _, cur := dst.snapshot(store.DefaultShard)
	if cur.ScannedBlock != head {
		t.Fatalf("重组后游标 = %d, 期望 %d", cur.ScannedBlock, head)
	}

	st := sc.Stats()
	if st.Reorgs != 1 {
		t.Fatalf("Reorgs = %d, 期望 1", st.Reorgs)
	}
	// 回滚条数 = 2000 - 1499 = 501 块。
	if st.RolledBackBlocks != 501 {
		t.Fatalf("RolledBackBlocks = %d, 期望 501", st.RolledBackBlocks)
	}

	// 日志里必须能直接读出「分叉点 + 回滚条数 + 重扫区间」。
	out := logs.String()
	for _, want := range []string{
		"reorg rolled back",
		"fork_point=1499",
		"rescan_from=1500",
		"rescan_to=2000",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("重组日志里缺少 %q，实际日志:\n%s", want, out)
		}
	}
}

// TestReorg_ConfirmedCursorAlsoRollsBack 验证回滚同时把确认游标退回去。
//
// 若不退，confirmed_block 会停在一条已经不存在的链上：
// 告警会把孤块上的转账当成「已确认到账」，正是 T6.3 的坑。
func TestReorg_ConfirmedCursorAlsoRollsBack(t *testing.T) {
	const head = 1000
	src := newFakeSource(head)
	dst := newMemStore()
	sc := New(src, dst, Config{
		BatchSize: 400, ChunkSize: 100, Concurrency: 2, ConfirmedLag: 50,
		MaxRollbackDepth: 1000,
	})

	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("首次 run: %v", err)
	}
	_, _, before := dst.snapshot(store.DefaultShard)
	if before.ConfirmedBlock != head-50 {
		t.Fatalf("确认位 = %d, 期望 %d", before.ConfirmedBlock, head-50)
	}

	src.fork(600, 7)
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("重组后 run: %v", err)
	}

	_, _, after := dst.snapshot(store.DefaultShard)
	if after.ScannedBlock != head {
		t.Fatalf("扫描位 = %d, 期望 %d", after.ScannedBlock, head)
	}
	// 重扫后确认位必须重新追上（也就是它确实被退回去过再前进），
	// 且永远不会指向一个库里不存在的块。
	if after.ConfirmedBlock != head-50 {
		t.Fatalf("确认位 = %d, 期望 %d", after.ConfirmedBlock, head-50)
	}
}

// ------------------------------------------------------------
// 验收 1b：链变短（dev 链 reset / debug_setHead 回退）
// ------------------------------------------------------------

// TestReorg_ChainShorterThanCursor 模拟 dev 链被 reset 到更低高度。
//
// 这是「只按最新块判断到账」最典型的翻车场景：节点现在的链头比我们的游标还低。
// 扫描器必须回滚到新的链头，而不是继续从游标+1 扫一个不存在的区块。
func TestReorg_ChainShorterThanCursor(t *testing.T) {
	const head = 1200
	src := newFakeSource(head)
	for n := uint64(0); n <= head; n++ {
		addTransferOn(src, n, 0, 1)
	}
	dst := newMemStore()
	sc := New(src, dst, Config{BatchSize: 500, ChunkSize: 100, Concurrency: 2, MaxRollbackDepth: 1000})

	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("首次 run: %v", err)
	}

	// 链被回退到 800（debug_setHead 的效果：更高的块都不存在了）。
	src.setHead(800)
	src.fork(801, 1) // 801 之上即使被再次撑高，哈希也变了

	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("链回退后 run: %v", err)
	}

	_, _, cur := dst.snapshot(store.DefaultShard)
	if cur.ScannedBlock != 800 {
		t.Fatalf("游标 = %d, 期望回滚到链头 800", cur.ScannedBlock)
	}
	assertStoreMatchesChain(t, src, dst, 800)
	if sc.Stats().Reorgs != 1 {
		t.Fatalf("Reorgs = %d, 期望 1", sc.Stats().Reorgs)
	}
}

// ------------------------------------------------------------
// 验收 2：回滚深度上限
// ------------------------------------------------------------

// TestReorg_TooDeepIsRefused 验证超过上限的分叉不回滚、不删数据。
//
// 没有上限时，一次「连错链」就能把半张表删掉。有上限时它变成一个
// 明确的错误，让人去确认，而不是不可恢复的损失。
func TestReorg_TooDeepIsRefused(t *testing.T) {
	const head = 2000
	src := newFakeSource(head)
	dst := newMemStore()
	sc := New(src, dst, Config{
		BatchSize: 500, ChunkSize: 100, Concurrency: 2, MaxRollbackDepth: 10,
	})

	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("首次 run: %v", err)
	}
	blocksBefore, transfersBefore, cursorBefore := dst.snapshot(store.DefaultShard)

	// 分叉点在 100：深度 1900 远超上限 10。
	src.fork(100, 9)

	_, _, err := sc.ScanBatch(context.Background())
	if !errors.Is(err, ErrReorgTooDeep) {
		t.Fatalf("期望 ErrReorgTooDeep, 实际 %v", err)
	}

	blocksAfter, transfersAfter, cursorAfter := dst.snapshot(store.DefaultShard)
	if blocksAfter != blocksBefore || transfersAfter != transfersBefore {
		t.Fatalf("深度超限却删了数据: blocks %d->%d transfers %d->%d",
			blocksBefore, blocksAfter, transfersBefore, transfersAfter)
	}
	if cursorAfter.ScannedBlock != cursorBefore.ScannedBlock {
		t.Fatalf("深度超限却动了游标: %d -> %d",
			cursorBefore.ScannedBlock, cursorAfter.ScannedBlock)
	}
}

// TestReorg_DefaultDepthLimit 验证默认上限是 64。
func TestReorg_DefaultDepthLimit(t *testing.T) {
	if got := (Config{}).withDefaults().MaxRollbackDepth; got != DefaultMaxRollbackDepth {
		t.Fatalf("默认回滚上限 = %d, 期望 %d", got, DefaultMaxRollbackDepth)
	}
	if DefaultMaxRollbackDepth != 64 {
		t.Fatalf("蓝图要求默认 64, 实际 %d", DefaultMaxRollbackDepth)
	}
}

// ------------------------------------------------------------
// 验收 3：回滚本身失败时不留半成品
// ------------------------------------------------------------

// TestReorg_RollbackFailureKeepsState 验证回滚事务失败时数据与游标都不变。
//
// 回滚是「删数据 + 退游标」，与 ApplyBatch 一样必须原子：
// 删了数据没退游标，下一批就会从一个空的区间继续扫（静默丢数据）。
func TestReorg_RollbackFailureKeepsState(t *testing.T) {
	const head = 1000
	src := newFakeSource(head)
	dst := newMemStore()
	sc := New(src, dst, Config{BatchSize: 500, ChunkSize: 100, Concurrency: 2, MaxRollbackDepth: 1000})

	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("首次 run: %v", err)
	}
	blocksBefore, transfersBefore, cursorBefore := dst.snapshot(store.DefaultShard)

	src.fork(700, 3)
	dst.rollbackErr = errors.New("simulated: rollback tx failed")

	_, _, err := sc.ScanBatch(context.Background())
	if err == nil {
		t.Fatal("期望回滚失败被返回")
	}
	if !errors.Is(err, dst.rollbackErr) {
		t.Fatalf("错误链里没有原始错误: %v", err)
	}

	blocksAfter, transfersAfter, cursorAfter := dst.snapshot(store.DefaultShard)
	if blocksAfter != blocksBefore || transfersAfter != transfersBefore ||
		cursorAfter.ScannedBlock != cursorBefore.ScannedBlock {
		t.Fatalf("回滚失败却留下了半成品: blocks %d->%d transfers %d->%d cursor %d->%d",
			blocksBefore, blocksAfter, transfersBefore, transfersAfter,
			cursorBefore.ScannedBlock, cursorAfter.ScannedBlock)
	}

	// 故障消失后重跑：同一次重组被正确处理。
	dst.rollbackErr = nil
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("恢复后 run: %v", err)
	}
	assertStoreMatchesChain(t, src, dst, head)
}

// ------------------------------------------------------------
// 不该被误判为重组的情形
// ------------------------------------------------------------

// TestReorg_NodeFailureIsNotReorg 验证节点故障不会被当成重组。
//
// 误判的代价：一次没有依据的回滚会删掉真实数据。
func TestReorg_NodeFailureIsNotReorg(t *testing.T) {
	src := newFakeSource(500)
	dst := newMemStore()
	sc := New(src, dst, Config{BatchSize: 200, ChunkSize: 50, Concurrency: 2})

	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("首次 run: %v", err)
	}
	blocksBefore, _, cursorBefore := dst.snapshot(store.DefaultShard)

	// 节点不可用：错误是可重试的节点分型，而不是「块不存在」。
	src.blockErr = errors.New("rpc http status 503: service unavailable")

	_, _, err := sc.ScanBatch(context.Background())
	if err == nil {
		t.Fatal("期望节点错误被返回")
	}
	blocksAfter, _, cursorAfter := dst.snapshot(store.DefaultShard)
	if dst.rollbacks != 0 {
		t.Fatalf("节点故障触发了 %d 次回滚", dst.rollbacks)
	}
	if blocksAfter != blocksBefore || cursorAfter.ScannedBlock != cursorBefore.ScannedBlock {
		t.Fatalf("节点故障却改了数据/游标")
	}
}
