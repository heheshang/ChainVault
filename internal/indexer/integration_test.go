//go:build integration

// 本文件是 T6.2 的集成验收测试（需要真实的 PostgreSQL）。
//
// 运行方式：
//
//	go test -tags integration ./internal/indexer/ -run Integration -v
//
// DATABASE_URL 未设置时会尝试从仓库根的 .env 读取；仍拿不到就 t.Skip。
//
// # 覆盖的验收项
//
//  1. 扫两批后无重复入库：count(*) 与唯一约束一致（DuplicateKeyCount == 0）。
//  2. kill -9 后重启，续扫起点正确（不丢不重）—— 子进程被 SIGKILL 真杀，
//     不是"模拟"。这是本题重点看的一条，所以用真进程 + 真数据库 + 真信号。
//  3. 中途注入 DB 错误 → 事务回滚、游标不超前。
//
// # 为什么 kill -9 必须用子进程
//
// 同进程内无法"杀死自己再继续测试"。用 exec.Command 启动测试二进制自身
// （通过环境变量切换到 worker 模式），父进程在任意时刻 SIGKILL 它，
// 得到的行为与线上 kill -9 完全一致：没有 defer、没有 rollback 回调、
// 没有优雅退出 —— 只有数据库里已经提交的那部分。
package indexer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"github.com/kiven/chain/vault/internal/store"
)

// itDSN 读取数据库连接串。
func itDSN(t *testing.T) string {
	t.Helper()
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	// 从包目录向上找 .env（仓库根）。
	_ = godotenv.Load("../../.env")
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	t.Skip("DATABASE_URL 未设置，跳过索引器集成测试")
	return ""
}

// openStore 打开真实 PG 并确认 schema 已迁移。
func openStore(t *testing.T, dsn string) *store.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.New(ctx, dsn)
	if err != nil {
		t.Skipf("连不上 PostgreSQL（%v），跳过集成测试", err)
	}
	t.Cleanup(st.Close)

	// schema 没迁移时提前给一句人话，而不是让后续 SQL 报 relation 不存在。
	if _, err := st.CountTransfers(ctx); err != nil {
		t.Skipf("transfers 表不可用（%v），先跑 make migrate", err)
	}
	return st
}

// deterministicChain 造一条确定性的内存链：块 0..head，每块一条转账。
//
// 子进程与父进程用同一套参数，因此「链」在两个进程里完全一致 ——
// 这是验证「重启后扫的是同一份数据」的前提。
func deterministicChain(head uint64) (*fakeSource, int) {
	src := newFakeSource(head)
	for n := uint64(0); n <= head; n++ {
		addTransferOn(src, n, 0, int64(n)+1)
	}
	return src, int(head) + 1
}

// ============================================================
// 验收 1：两批后无重复
// ============================================================

// TestIntegration_TwoBatchesNoDuplicates 验证入库计数与唯一约束一致。
func TestIntegration_TwoBatchesNoDuplicates(t *testing.T) {
	dsn := itDSN(t)
	st := openStore(t, dsn)
	ctx := context.Background()

	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	const head = 1500
	src, wantTransfers := deterministicChain(head)

	sc := New(src, st, Config{BatchSize: 1000, ChunkSize: 200, Concurrency: 4})

	// 批 1：块 0..999
	if adv, _, err := sc.ScanBatch(ctx); err != nil || !adv {
		t.Fatalf("批 1: advanced=%v err=%v", adv, err)
	}
	if n, err := st.CountTransfers(ctx); err != nil || n != 1000 {
		t.Fatalf("批 1 后 transfers=%d err=%v，期望 1000", n, err)
	}
	// 批 2：块 1000..1500
	if adv, _, err := sc.ScanBatch(ctx); err != nil || !adv {
		t.Fatalf("批 2: advanced=%v err=%v", adv, err)
	}

	got, err := st.CountTransfers(ctx)
	if err != nil {
		t.Fatalf("count transfers: %v", err)
	}
	want := wantTransfers
	if got != int64(want) {
		t.Fatalf("count(*) = %d, 期望 %d", got, want)
	}

	// 「与唯一约束一致」：按主键分组不得有重复组。
	dup, err := st.DuplicateKeyCount(ctx)
	if err != nil {
		t.Fatalf("duplicate count: %v", err)
	}
	if dup != 0 {
		t.Fatalf("存在 %d 组重复的 (tx_hash, log_index)", dup)
	}

	blocks, err := st.CountBlocks(ctx)
	if err != nil {
		t.Fatalf("count blocks: %v", err)
	}
	if blocks != int64(head)+1 {
		t.Fatalf("blocks = %d, 期望 %d", blocks, head+1)
	}

	cur, err := st.LoadCursor(ctx, store.DefaultShard)
	if err != nil {
		t.Fatalf("load cursor: %v", err)
	}
	if !cur.Exists || cur.ScannedBlock != head {
		t.Fatalf("游标 = %+v, 期望 scanned=%d", cur, head)
	}

	// 再扫一次同区间：唯一约束（DO NOTHING）必须让它变成空操作。
	if adv, _, err := sc.ScanBatch(ctx); err != nil {
		t.Fatalf("重复扫描: %v", err)
	} else if adv {
		t.Fatalf("已追平却仍推进")
	}
	if got2, _ := st.CountTransfers(ctx); got2 != got {
		t.Fatalf("重复扫描产生了新行: %d -> %d", got, got2)
	}
}

// ============================================================
// 验收 3：注入 DB 错误 → 事务回滚、游标不超前
// ============================================================

// TestIntegration_DBErrorRollsBackCursor 在「数据已写入、事务未提交」的瞬间
// 注入一个错误，验证游标停在上一批、数据一条不多。
//
// 这条验收的可观测形态：注入错误后 transfers 计数必须【完全不变】。
// 如果只检查游标，一个"先写数据、后写游标、出错时只跳过游标"的实现
// 也能骗过测试 —— 但那样的实现在真崩溃下会丢/重。
func TestIntegration_DBErrorRollsBackCursor(t *testing.T) {
	dsn := itDSN(t)
	st := openStore(t, dsn)
	ctx := context.Background()

	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	const head = 2500
	src, _ := deterministicChain(head)
	sc := New(src, st, Config{BatchSize: 1000, ChunkSize: 200, Concurrency: 2})

	// 批 1 正常提交。
	if _, _, err := sc.ScanBatch(ctx); err != nil {
		t.Fatalf("批 1: %v", err)
	}
	beforeTransfers, _ := st.CountTransfers(ctx)
	beforeBlocks, _ := st.CountBlocks(ctx)
	beforeCursor, _ := st.LoadCursor(ctx, store.DefaultShard)

	// 批 2：数据写完、COMMIT 之前注入错误（模拟 DB 抖动 / 连接被杀）。
	injected := errors.New("injected: connection reset by peer")
	st.SetAfterWriteHook(func() error { return injected })
	_, _, err := sc.ScanBatch(ctx)
	if err == nil {
		t.Fatal("期望 ScanBatch 返回注入的错误")
	}
	if !errors.Is(err, injected) {
		t.Fatalf("错误链里没有原始错误: %v", err)
	}

	// 事务必须回滚：数据与游标都不能前进。
	afterTransfers, _ := st.CountTransfers(ctx)
	afterBlocks, _ := st.CountBlocks(ctx)
	afterCursor, _ := st.LoadCursor(ctx, store.DefaultShard)

	if afterTransfers != beforeTransfers {
		t.Fatalf("事务回滚后 transfers 变了: %d -> %d", beforeTransfers, afterTransfers)
	}
	if afterBlocks != beforeBlocks {
		t.Fatalf("事务回滚后 blocks 变了: %d -> %d", beforeBlocks, afterBlocks)
	}
	if afterCursor.ScannedBlock != beforeCursor.ScannedBlock {
		t.Fatalf("事务回滚后游标前进了: %d -> %d", beforeCursor.ScannedBlock, afterCursor.ScannedBlock)
	}

	// 故障消失后继续：从同一批重扫，最终数据完整且无重复。
	st.SetAfterWriteHook(nil)
	if err := sc.Run(ctx); err != nil {
		t.Fatalf("恢复后 run: %v", err)
	}
	finalTransfers, _ := st.CountTransfers(ctx)
	if finalTransfers != int64(head)+1 {
		t.Fatalf("恢复后 transfers = %d, 期望 %d", finalTransfers, head+1)
	}
	if dup, _ := st.DuplicateKeyCount(ctx); dup != 0 {
		t.Fatalf("恢复后出现 %d 组重复", dup)
	}
}

// ============================================================
// 验收 2：kill -9 后重启，续扫不丢不重
// ============================================================

// workerEnv 是「本进程以 worker 模式运行」的开关。
const workerEnv = "CHAINVAULT_IT_WORKER"

// workerHeadEnv 指定 worker 要扫的链高。
const workerHeadEnv = "CHAINVAULT_IT_WORKER_HEAD"

// TestIntegration_WorkerProcess 不是测试，而是被父测试拉起的子进程入口。
//
// 它只在 CHAINVAULT_IT_WORKER=1 时干活；否则立即返回（父进程跑正常测试时会看到它）。
func TestIntegration_WorkerProcess(t *testing.T) {
	if os.Getenv(workerEnv) != "1" {
		t.Skip("仅作为 kill -9 场景的子进程入口")
	}
	dsn := os.Getenv("DATABASE_URL")
	head := uint64(3000)
	if v := os.Getenv(workerHeadEnv); v != "" {
		fmt.Sscanf(v, "%d", &head)
	}

	st, err := store.New(context.Background(), dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "worker: open store:", err)
		os.Exit(2)
	}
	defer st.Close()

	src, _ := deterministicChain(head)
	sc := New(src, st, Config{
		BatchSize:   100,
		ChunkSize:   50,
		Concurrency: 2,
	})
	// 一直扫到链头；被 SIGKILL 打断时死在这里，没有任何清理动作。
	if err := sc.Run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "worker: run:", err)
		os.Exit(3)
	}
	os.Exit(0)
}

// TestIntegration_Kill9Resume 用真 SIGKILL 验证重启续扫。
func TestIntegration_Kill9Resume(t *testing.T) {
	dsn := itDSN(t)
	st := openStore(t, dsn)
	ctx := context.Background()

	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	// 链足够长，保证 kill 落在中途而不是"已经扫完"。
	// 太短的链会让这条测试变成空转：进程早就优雅退出，kill 无从验证。
	const head = uint64(20000)

	start := func() *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=TestIntegration_WorkerProcess", "-test.v")
		cmd.Env = append(os.Environ(),
			workerEnv+"=1",
			"DATABASE_URL="+dsn,
			workerHeadEnv+"="+fmt.Sprint(head),
		)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("启动 worker: %v", err)
		}
		return cmd
	}

	// 第一次运行：给它一点时间提交几批，然后 SIGKILL。
	first := start()
	time.Sleep(800 * time.Millisecond)
	if err := first.Process.Kill(); err != nil { // Kill 在 Unix 上是 SIGKILL
		t.Fatalf("kill -9: %v", err)
	}
	_ = first.Wait() // 退出码非 0 是预期（被信号杀死）

	// 崩溃后的即时状态必须自洽：数据量与游标严格对应，
	// 且没有任何重复 —— 「自洽」正是同事务带来的性质。
	midCursor, err := st.LoadCursor(ctx, store.DefaultShard)
	if err != nil {
		t.Fatalf("load cursor: %v", err)
	}
	midTransfers, err := st.CountTransfers(ctx)
	if err != nil {
		t.Fatalf("count transfers: %v", err)
	}
	midBlocks, err := st.CountBlocks(ctx)
	if err != nil {
		t.Fatalf("count blocks: %v", err)
	}
	if !midCursor.Exists {
		t.Fatalf("被 kill 后游标行应当存在（第一批发完才会被杀）")
	}
	wantAtCursor := int64(midCursor.ScannedBlock) + 1
	if midBlocks != wantAtCursor {
		t.Fatalf("崩溃后 blocks(%d) 与游标(%d) 不自洽", midBlocks, midCursor.ScannedBlock)
	}
	if midTransfers != wantAtCursor {
		t.Fatalf("崩溃后 transfers(%d) 与游标(%d) 不自洽（丢或重）", midTransfers, midCursor.ScannedBlock)
	}
	if dup, _ := st.DuplicateKeyCount(ctx); dup != 0 {
		t.Fatalf("崩溃后出现 %d 组重复", dup)
	}
	if midCursor.ScannedBlock >= head {
		t.Fatalf("kill 落在扫描完成之后（scanned=%d），本次崩溃场景无效", midCursor.ScannedBlock)
	}
	t.Logf("kill -9 后: scanned=%d blocks=%d transfers=%d",
		midCursor.ScannedBlock, midBlocks, midTransfers)

	// 重启：必须从游标处继续，最终总数等于链高 + 1，且零重复。
	second := start()
	if err := second.Wait(); err != nil {
		t.Fatalf("重启后 worker 未正常完成: %v", err)
	}

	finalCursor, _ := st.LoadCursor(ctx, store.DefaultShard)
	finalTransfers, _ := st.CountTransfers(ctx)
	finalBlocks, _ := st.CountBlocks(ctx)
	if finalCursor.ScannedBlock != head {
		t.Fatalf("续扫终点 = %d, 期望 %d", finalCursor.ScannedBlock, head)
	}
	if finalTransfers != int64(head)+1 {
		t.Fatalf("续扫后 transfers = %d, 期望 %d（不丢不重）", finalTransfers, head+1)
	}
	if finalBlocks != int64(head)+1 {
		t.Fatalf("续扫后 blocks = %d, 期望 %d", finalBlocks, head+1)
	}
	if dup, _ := st.DuplicateKeyCount(ctx); dup != 0 {
		t.Fatalf("续扫后出现 %d 组重复", dup)
	}
}
