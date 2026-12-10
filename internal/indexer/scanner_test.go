package indexer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/store"
)

// newTestScanner 造一个扫描器：链头 head，批量 batchSize，chunkSize chunk。
func newTestScanner(src Source, dst CursorStore, batchSize, chunkSize uint64, conc int) *Scanner {
	return New(src, dst, Config{
		BatchSize:   batchSize,
		ChunkSize:   chunkSize,
		Concurrency: conc,
	})
}

// addTransferOn 在 src 的第 block 块上加一条转账。
func addTransferOn(src *fakeSource, block uint64, logIndex uint32, amount int64) chain.Transfer {
	t := chain.Transfer{
		Token:    chain.NormalizeAddress("0x0000000000000000000000000000000000000001"),
		From:     chain.NormalizeAddress("0x0000000000000000000000000000000000000002"),
		To:       chain.NormalizeAddress("0x0000000000000000000000000000000000000003"),
		Amount:   bigInt(amount),
		TxHash:   chain.Hash(fmt.Sprintf("0x%064x", block)),
		Block:    block,
		LogIndex: logIndex,
	}
	src.addTransfer(t)
	return t
}

// ------------------------------------------------------------
// 验收 1：扫两批后无重复入库
// ------------------------------------------------------------

// TestTwoBatches_NoDuplicates 验证「扫两批后无重复入库：
// SELECT count(*) 与唯一约束一致」。
//
// 「与唯一约束一致」在这里的含义是：行数 == 唯一键（tx_hash, log_index）
// 的个数。主键存在不代表数据没重复（比如某次写入绕过了约束），
// 所以断言的是唯一键去重后的数量，而不是简单比较两次 count。
func TestTwoBatches_NoDuplicates(t *testing.T) {
	// 1500 块 / 每批 1000 → 两批（第二批 500 块）。
	src := newFakeSource(1500)
	// 每块 2 条转账，其中块 1000 上放 3 条 —— 覆盖「一笔区块多条日志」。
	wantTransfers := 0
	for n := uint64(0); n <= 1500; n++ {
		addTransferOn(src, n, 0, 100)
		wantTransfers++
		if n < 1500 {
			addTransferOn(src, n, 1, 200)
			wantTransfers++
		}
	}
	// 块 500 上追加第三条（同块多日志）。
	addTransferOn(src, 500, 2, 300)
	wantTransfers++

	dst := newMemStore()
	sc := newTestScanner(src, dst, 1000, 200, 4)

	// 第一批
	if adv, _, err := sc.ScanBatch(context.Background()); err != nil || !adv {
		t.Fatalf("batch 1: advanced=%v err=%v", adv, err)
	}
	_, afterFirst, cur1 := dst.snapshot(store.DefaultShard)
	// 批 1 覆盖块 0..999（1000 块）。
	if cur1.ScannedBlock != 999 {
		t.Fatalf("批 1 后游标 = %d, 期望 999", cur1.ScannedBlock)
	}

	// 第二批
	if adv, next, err := sc.ScanBatch(context.Background()); err != nil || !adv {
		t.Fatalf("batch 2: advanced=%v next=%d err=%v", adv, next, err)
	}
	blocks, afterSecond, cur2 := dst.snapshot(store.DefaultShard)

	if cur2.ScannedBlock != 1500 {
		t.Fatalf("批 2 后游标 = %d, 期望 1500", cur2.ScannedBlock)
	}
	if blocks != 1501 {
		t.Fatalf("blocks 行数 = %d, 期望 1501", blocks)
	}
	if afterSecond != wantTransfers {
		t.Fatalf("transfers 行数 = %d, 期望 %d", afterSecond, wantTransfers)
	}
	// 两批之间不可能产生重复：第二次数量的增量必须等于这一批应写入的条数。
	if afterSecond == afterFirst {
		t.Fatalf("第二批没有写入任何转账（%d -> %d）", afterFirst, afterSecond)
	}

	// 再跑一次同样的区间：幂等，不应多出任何行。
	if adv, _, err := sc.ScanBatch(context.Background()); err != nil {
		t.Fatalf("batch 3 (已追平): %v", err)
	} else if adv {
		t.Fatalf("链头已追平，不应再推进")
	}
	_, afterIdle, cur3 := dst.snapshot(store.DefaultShard)
	if afterIdle != afterSecond || cur3.ScannedBlock != 1500 {
		t.Fatalf("追平后状态被改动: transfers %d->%d, cursor %d", afterSecond, afterIdle, cur3.ScannedBlock)
	}
}

// ------------------------------------------------------------
// 验收 2：kill -9 后重启，续扫起点正确（不丢不重）
// ------------------------------------------------------------

// TestResumeAfterCrash_NoLossNoDup 模拟进程被 kill -9：
//
// kill -9 的语义是「进程立即消失，没有任何清理代码执行」。在内存测试里
// 等价于：丢掉整个 Scanner 与 memStore 之外的一切（本例保留 store 作为
// 「已落盘的数据」），用一个全新的 Scanner 重新开始。
//
// 关键断言：
//   - 重启后从「上一次成功提交的批次的下一块」继续（游标来自库，不是内存计);
//   - 崩溃点所在批次的数据要么全在、要么全不在（由 store 的事务语义保证）；
//   - 最终总数据量与一次性扫完完全一致。
func TestResumeAfterCrash_NoLossNoDup(t *testing.T) {
	const head = 2500
	const batchSize = 1000

	newChain := func() (*fakeSource, int) {
		src := newFakeSource(head)
		n := 0
		for b := uint64(0); b <= head; b++ {
			addTransferOn(src, b, 0, 1)
			n++
		}
		return src, n
	}

	src, want := newChain()
	dst := newMemStore()

	// 第一次运行：只跑两批（模拟扫到一半被 kill -9）。
	sc1 := newTestScanner(src, dst, batchSize, 200, 4)
	sc1.cfg.MaxBatches = 2
	if err := sc1.Run(context.Background()); err != nil {
		t.Fatalf("run 1: %v", err)
	}
	_, midTransfers, midCursor := dst.snapshot(store.DefaultShard)
	// 两批 = 块 0..1999。
	if midCursor.ScannedBlock != 1999 {
		t.Fatalf("崩溃前游标 = %d, 期望 1999", midCursor.ScannedBlock)
	}
	if midTransfers != 2000 {
		t.Fatalf("崩溃前 transfers = %d, 期望 2000", midTransfers)
	}

	// 进程"死了"：sc1 被丢弃。重启：新 Scanner，同一个 store。
	sc2 := newTestScanner(src, dst, batchSize, 200, 4)
	if err := sc2.Run(context.Background()); err != nil {
		t.Fatalf("run 2: %v", err)
	}

	_, finalTransfers, cursor := dst.snapshot(store.DefaultShard)
	if cursor.ScannedBlock != head {
		t.Fatalf("续扫后游标 = %d, 期望 %d", cursor.ScannedBlock, head)
	}
	if finalTransfers != want {
		t.Fatalf("续扫后 transfers = %d, 期望 %d（不丢不重）", finalTransfers, want)
	}

	// 再重启一次：不应产生任何新增（游标已到链头）。
	sc3 := newTestScanner(src, dst, batchSize, 200, 4)
	if err := sc3.Run(context.Background()); err != nil {
		t.Fatalf("run 3: %v", err)
	}
	_, again, _ := dst.snapshot(store.DefaultShard)
	if again != finalTransfers {
		t.Fatalf("第三次启动又有写入: %d -> %d", finalTransfers, again)
	}
}

// TestCrashAfterWriteBeforeCommit_NoPartialState 验证「提交前崩溃」：
// 数据写进去了、但事务没提交 —— 从外部看这批次等于没发生。
//
// 这是 T6.2 第三条验收（中途注入 DB 错误 → 事务回滚）的崩溃版本。
// 在真 PG 上，未提交的 INSERT 在连接断开后被 ROLLBACK；
// 这里用 memStore 的 failAfterWrite 精确复刻那一刻。
func TestCrashAfterWriteBeforeCommit_NoPartialState(t *testing.T) {
	src := newFakeSource(500)
	for n := uint64(0); n <= 500; n++ {
		addTransferOn(src, n, 0, 1)
	}
	dst := newMemStore()
	dst.failAfterWrite = true

	sc := newTestScanner(src, dst, 1000, 200, 2)
	_, _, err := sc.ScanBatch(context.Background())
	if err == nil {
		t.Fatal("期望 ScanBatch 失败（模拟提交前崩溃）")
	}

	blocks, transfers, cursor := dst.snapshot(store.DefaultShard)
	if blocks != 0 || transfers != 0 {
		t.Fatalf("事务未提交却有数据落盘: blocks=%d transfers=%d", blocks, transfers)
	}
	if cursor.Exists && cursor.ScannedBlock != 0 {
		t.Fatalf("事务未提交却推进了游标: %d", cursor.ScannedBlock)
	}

	// 故障消失后重试同一批：数据完整写入（证明失败没有留下半成品）。
	dst.failAfterWrite = false
	if adv, _, err := sc.ScanBatch(context.Background()); err != nil || !adv {
		t.Fatalf("重试: advanced=%v err=%v", adv, err)
	}
	blocks, transfers, cursor = dst.snapshot(store.DefaultShard)
	if blocks != 501 || transfers != 501 || cursor.ScannedBlock != 500 {
		t.Fatalf("重试后状态不对: blocks=%d transfers=%d cursor=%d", blocks, transfers, cursor.ScannedBlock)
	}
}

// ------------------------------------------------------------
// 验收 3：注入 DB 错误 → 事务回滚、游标不超前
// ------------------------------------------------------------

// TestInjectedDBError_CursorNotAhead 验证：写入失败时游标停在上一批。
//
// 这是三条验收里最容易被「实现成看起来对」的一条：
// 只要在出错分支里 return 而不写游标，测试就过了 —— 但那只是表面正确。
// 真正的保障是「写数据和写游标在同一个事务里」，即调用方【没有机会】
// 单独写游标。本包的 CursorStore 接口只暴露 ApplyBatch，就是这个结构的落地。
func TestInjectedDBError_CursorNotAhead(t *testing.T) {
	src := newFakeSource(3000)
	for n := uint64(0); n <= 3000; n++ {
		addTransferOn(src, n, 0, 7)
	}
	dst := newMemStore()
	sc := newTestScanner(src, dst, 1000, 100, 4)

	// 第 1 批成功。
	if _, _, err := sc.ScanBatch(context.Background()); err != nil {
		t.Fatalf("batch 1: %v", err)
	}
	_, t1, c1 := dst.snapshot(store.DefaultShard)
	if c1.ScannedBlock != 999 || t1 != 1000 {
		t.Fatalf("批 1 后: transfers=%d cursor=%d", t1, c1.ScannedBlock)
	}

	// 第 2 批注入 DB 错误。
	dst.applyErr = errors.New("simulated: connection reset by peer")
	_, _, err := sc.ScanBatch(context.Background())
	if err == nil {
		t.Fatal("期望注入的 DB 错误被返回")
	}
	if !errors.Is(err, dst.applyErr) {
		t.Fatalf("错误链里没有原始 DB 错误: %v", err)
	}
	_, t2, c2 := dst.snapshot(store.DefaultShard)
	if c2.ScannedBlock != 999 {
		t.Fatalf("失败后游标前进了: %d (期望 999)", c2.ScannedBlock)
	}
	if t2 != t1 {
		t.Fatalf("失败后数据变了: transfers %d -> %d", t1, t2)
	}

	// 错误恢复后从同一批重扫，最终一致。
	dst.applyErr = nil
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("run after recovery: %v", err)
	}
	blocks, transfers, cursor := dst.snapshot(store.DefaultShard)
	if cursor.ScannedBlock != 3000 {
		t.Fatalf("恢复后游标 = %d, 期望 3000", cursor.ScannedBlock)
	}
	if blocks != 3001 || transfers != 3001 {
		t.Fatalf("恢复后 blocks=%d transfers=%d, 期望 3001/3001", blocks, transfers)
	}
}

// ------------------------------------------------------------
// 拉取阶段：并发形状与区间语义
// ------------------------------------------------------------

// TestFetch_LogsCallsAreChunkedNotPerBlock 验证「并发」的含义是
// 「按 chunk 并发请求」，而不是「每块一次请求」。
//
// 这条断言是性能正确性的护栏：一旦有人把 eth_getLogs 改成逐块调用，
// 2000 万块的场景会从 2 万批 × 5 次请求变成 2000 万次请求 ——
// 功能测试仍然全绿，但线上会被限流打死（正是本题的自问）。
func TestFetch_LogsCallsAreChunkedNotPerBlock(t *testing.T) {
	const head = 999
	src := newFakeSource(head)
	for n := uint64(0); n <= head; n++ {
		addTransferOn(src, n, 0, 1)
	}
	dst := newMemStore()

	// 批次 1000 块、chunk 200 → 每批 5 次日志请求。
	sc := newTestScanner(src, dst, 1000, 200, 4)
	if _, _, err := sc.ScanBatch(context.Background()); err != nil {
		t.Fatalf("ScanBatch: %v", err)
	}

	wantLogsCalls := 5
	if src.logsCalls != wantLogsCalls {
		t.Fatalf("eth_getLogs 调用次数 = %d, 期望 %d（不是每块一次）", src.logsCalls, wantLogsCalls)
	}
	// 区块头是逐块读的（eth_getBlockByNumber 没有区间形式），
	// 但它们是并发执行的，且调用了 1000 次 —— 与日志请求数量级不同。
	//
	// 本例只有一批、且库是空的：空库没有「我们扫过的链」可比，
	// 重组检测（T6.3）一次都不发生，所以这里恰好是 head+1。
	if src.blockCalls != head+1 {
		t.Fatalf("eth_getBlockByNumber 调用次数 = %d, 期望 %d", src.blockCalls, head+1)
	}
}

// rogueSource 在正常结果之外塞一条"区间外"的日志，模拟节点/代理返回脏数据。
type rogueSource struct {
	Source
	rogue chain.Transfer
}

func (r rogueSource) Transfers(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error) {
	list, err := r.Source.Transfers(ctx, q)
	if err != nil {
		return nil, err
	}
	return append(list, r.rogue), nil
}

// plainSource 刻意隐藏 BlocksByNumber，用来覆盖「Source 没有批量能力」的退化路径。
//
// 这条路径必须存在且被测试：测试里的 fake 全都实现了批量接口，
// 一旦退化路径写坏了，只有真节点降级时才会暴露 —— 那是最难复现的场合。
type plainSource struct {
	Source
}

// TestFetchBlocks_FallbackWithoutBatchSource 验证逐块退化路径的数据正确性。
func TestFetchBlocks_FallbackWithoutBatchSource(t *testing.T) {
	base := newFakeSource(500)
	for n := uint64(0); n <= 500; n++ {
		addTransferOn(base, n, 0, int64(n))
	}
	src := plainSource{Source: base}
	dst := newMemStore()

	// ChunkSize 100、并发 3：逐块读但按 chunk 并发。
	sc := New(src, dst, Config{BatchSize: 500, ChunkSize: 100, Concurrency: 3})
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}

	blocks, transfers, cursor := dst.snapshot(store.DefaultShard)
	if blocks != 501 {
		t.Fatalf("blocks = %d, 期望 501", blocks)
	}
	if transfers != 501 {
		t.Fatalf("transfers = %d, 期望 501", transfers)
	}
	if cursor.ScannedBlock != 500 {
		t.Fatalf("游标 = %d, 期望 500", cursor.ScannedBlock)
	}
	// 退化路径必须是逐块调用（这正是"慢"的代价，也是它存在的理由）。
	//
	// 503 = 501 次逐块读取 + 2 次重组检测：Run 先扫一批 0..500，
	// 再打一批时游标已存在，每批开始前读一次「游标所指的块」比哈希
	// （T6.3）。它是每批一次的固定开销，不是逐块读取。
	if base.blockCalls != 503 {
		t.Fatalf("blockCalls = %d, 期望 503（501 逐块 + 2 次重组检测）", base.blockCalls)
	}
}

// TestFetch_LogOutsideRangeIsRejected 验证节点返回区间外日志时被拒绝。
//
// 这类数据必须拒绝的理由：transfers.block_number 会指向本批次没写过的块，
// 外键立刻失败；而"把区间外的块也顺手写进去"会让游标与数据范围脱节 ——
// 表面上不报错，实际已经多扫了不该扫的区间。
func TestFetch_LogOutsideRangeIsRejected(t *testing.T) {
	base := newFakeSource(10)
	src := rogueSource{
		Source: base,
		rogue: chain.Transfer{
			Token:    chain.NormalizeAddress("0x0000000000000000000000000000000000000001"),
			From:     chain.NormalizeAddress("0x0000000000000000000000000000000000000002"),
			To:       chain.NormalizeAddress("0x0000000000000000000000000000000000000003"),
			Amount:   bigInt(1),
			TxHash:   chain.Hash("0xabc"),
			Block:    99, // 远超本次区间 [0,10]
			LogIndex: 0,
		},
	}
	dst := newMemStore()
	sc := newTestScanner(src, dst, 100, 5, 2)

	_, _, err := sc.ScanBatch(context.Background())
	if err == nil {
		t.Fatal("期望报错（区间外日志），实际为 nil")
	}
	blocks, transfers, _ := dst.snapshot(store.DefaultShard)
	if blocks != 0 || transfers != 0 {
		t.Fatalf("错误批次不应写入任何数据: blocks=%d transfers=%d", blocks, transfers)
	}
}

// TestFetch_DetectsBrokenChain 验证父哈希不匹配被检出。
func TestFetch_DetectsBrokenChain(t *testing.T) {
	src := newFakeSource(10)
	// 篡改第 5 块的父哈希，制造断链。
	bad := src.makeBlock(5)
	bad.ParentHash = hashOf("somewhere-else")
	src.blocks[5] = bad

	dst := newMemStore()
	sc := newTestScanner(src, dst, 100, 5, 2)

	_, _, err := sc.ScanBatch(context.Background())
	if !errors.Is(err, ErrChainDiscontinuity) {
		t.Fatalf("期望 ErrChainDiscontinuity, 实际 %v", err)
	}
	blocks, _, _ := dst.snapshot(store.DefaultShard)
	if blocks != 0 {
		t.Fatalf("断链批次不应写入: blocks=%d", blocks)
	}
}

// ------------------------------------------------------------
// 起点与游标语义
// ------------------------------------------------------------

// TestStartBlock_OnlyAppliesOnEmptyDB 验证 StartBlock 只对空库生效。
//
// 这条容易写错的地方：重启时把 StartBlock 当成"每次启动的起点"，
// 结果每次重启都从 StartBlock 重扫 —— 功能上不丢，但可能白扫几百万块。
func TestStartBlock_OnlyAppliesOnEmptyDB(t *testing.T) {
	src := newFakeSource(3000)
	// 只给 2000 之后的块加转账，验证起点以下不会被扫。
	for n := uint64(2000); n <= 3000; n++ {
		addTransferOn(src, n, 0, 1)
	}
	dst := newMemStore()

	sc := New(src, dst, Config{
		StartBlock:  2000,
		BatchSize:   500,
		ChunkSize:   100,
		Concurrency: 2,
	})
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	blocks, transfers, cursor := dst.snapshot(store.DefaultShard)
	if cursor.ScannedBlock != 3000 {
		t.Fatalf("游标 = %d, 期望 3000", cursor.ScannedBlock)
	}
	if blocks != 1001 {
		t.Fatalf("blocks = %d, 期望 1001（从 2000 起）", blocks)
	}

	// 重启：StartBlock 不应再把游标拉回。
	dst2 := dst // 同一个库
	sc2 := New(src, dst2, Config{StartBlock: 2000, BatchSize: 500, ChunkSize: 100, Concurrency: 2})
	if err := sc2.Run(context.Background()); err != nil {
		t.Fatalf("run2: %v", err)
	}
	blocks2, transfers2, _ := dst2.snapshot(store.DefaultShard)
	if blocks2 != blocks || transfers2 != transfers {
		t.Fatalf("重启后重扫了旧区间: blocks %d->%d transfers %d->%d", blocks, blocks2, transfers, transfers2)
	}
}

// TestConfirmedLag 验证双游标的确认位落后量。
func TestConfirmedLag(t *testing.T) {
	src := newFakeSource(1200)
	dst := newMemStore()
	sc := New(src, dst, Config{BatchSize: 1000, ChunkSize: 200, Concurrency: 2, ConfirmedLag: 12})

	if _, _, err := sc.ScanBatch(context.Background()); err != nil {
		t.Fatalf("ScanBatch: %v", err)
	}
	_, _, c := dst.snapshot(store.DefaultShard)
	if c.ScannedBlock != 999 {
		t.Fatalf("scanned = %d, 期望 999", c.ScannedBlock)
	}
	if c.ConfirmedBlock != 987 {
		t.Fatalf("confirmed = %d, 期望 987（落后 12 块）", c.ConfirmedBlock)
	}
}

// TestConfigDefaults 覆盖「批次大小、并发度可配置」。
func TestConfigDefaults(t *testing.T) {
	got := Config{}.withDefaults()
	if got.BatchSize != DefaultBatchSize {
		t.Fatalf("BatchSize = %d, 期望 %d", got.BatchSize, DefaultBatchSize)
	}
	if got.ChunkSize != DefaultChunkSize {
		t.Fatalf("ChunkSize = %d, 期望 %d", got.ChunkSize, DefaultChunkSize)
	}
	if got.Concurrency != DefaultConcurrency {
		t.Fatalf("Concurrency = %d, 期望 %d", got.Concurrency, DefaultConcurrency)
	}
	if got.Shard != store.DefaultShard {
		t.Fatalf("Shard = %q, 期望 %q", got.Shard, store.DefaultShard)
	}

	// 并发度不得超过批内 chunk 数（多余的 worker 无事可做）。
	small := Config{BatchSize: 100, ChunkSize: 50, Concurrency: 8}.withDefaults()
	if small.Concurrency != 2 {
		t.Fatalf("并发度应被压到 chunk 数 2，实际 %d", small.Concurrency)
	}

	// 显式配置必须被尊重。
	custom := Config{BatchSize: 333, ChunkSize: 33, Concurrency: 3}.withDefaults()
	if custom.BatchSize != 333 || custom.ChunkSize != 33 || custom.Concurrency != 3 {
		t.Fatalf("显式配置被改写: %+v", custom)
	}
}

// TestNilDependencies 验证依赖缺失时返回明确错误而不是 panic。
func TestNilDependencies(t *testing.T) {
	if err := New(nil, newMemStore(), Config{}).Run(context.Background()); !errors.Is(err, ErrNilSource) {
		t.Fatalf("期望 ErrNilSource, 实际 %v", err)
	}
	if err := New(newFakeSource(1), nil, Config{}).Run(context.Background()); !errors.Is(err, ErrNilStore) {
		t.Fatalf("期望 ErrNilStore, 实际 %v", err)
	}
}

// TestCursorWithoutData_RefusesToRun 验证「单独清表、留下游标」时启动被拒绝。
//
// 这条守卫防的是最坏的一类故障：静默丢数据。场景很具体 ——
// 有人为了腾地方 `TRUNCATE blocks`（或改了分片配置、导入了不完整的备份），
// 游标还在说「已扫到 500」。没有守卫的话索引器从 501 继续，
// 0..500 的数据永远补不回来，而日志、指标、健康检查全都正常。
func TestCursorWithoutData_RefusesToRun(t *testing.T) {
	src := newFakeSource(600)
	for n := uint64(0); n <= 600; n++ {
		addTransferOn(src, n, 0, int64(n)+1)
	}
	dst := newMemStore()

	// 先正常扫出一批数据。
	sc := newTestScanner(src, dst, 500, 100, 2)
	if err := sc.Run(context.Background()); err != nil {
		t.Fatalf("首次 run: %v", err)
	}
	cur, _ := dst.LoadCursor(context.Background(), store.DefaultShard)
	if cur.ScannedBlock != 600 {
		t.Fatalf("游标 = %d, 期望 600（两批扫到链头）", cur.ScannedBlock)
	}

	// 模拟「有人清了数据表，但没动游标」。
	dst.mu.Lock()
	dst.blockSet = make(map[uint64]chain.Block)
	dst.transferSet = make(map[string]chain.Transfer)
	dst.mu.Unlock()

	// 重启必须失败，且明确指出问题与修法。
	err := newTestScanner(src, dst, 500, 100, 2).Run(context.Background())
	if !errors.Is(err, ErrCursorWithoutData) {
		t.Fatalf("期望 ErrCursorWithoutData, 实际 %v", err)
	}
	if !strings.Contains(err.Error(), "DELETE FROM scan_cursor") {
		t.Fatalf("错误信息里应给出修复方式, 实际: %v", err)
	}

	// 按提示重置游标后，可以重新从头扫。
	if err := dst.reset(context.Background()); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if err := newTestScanner(src, dst, 500, 100, 2).Run(context.Background()); err != nil {
		t.Fatalf("重置后 run: %v", err)
	}
	blocks, transfers, _ := dst.snapshot(store.DefaultShard)
	if blocks != 601 || transfers != 601 {
		t.Fatalf("重置后 blocks=%d transfers=%d, 期望 601/601", blocks, transfers)
	}
}

// TestContextCanceledReturnsNil 验证 ctx 取消不算错误（长驻进程优雅退出）。
func TestContextCanceledReturnsNil(t *testing.T) {
	src := newFakeSource(100)
	dst := newMemStore()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	sc := newTestScanner(src, dst, 10, 5, 2)
	if err := sc.Run(ctx); err != nil {
		t.Fatalf("ctx 取消应返回 nil, 实际 %v", err)
	}
}
