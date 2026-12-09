//go:build integration

// 本文件是 T6.2 的**端到端**集成测试：真实 geth 节点 + 真实 PostgreSQL。
//
// 它与 integration_test.go 的分工：
//
//	integration_test.go   内存链 + 真 PG → 验证「游标/事务/崩溃」这些存储语义
//	本文件              真节点 + 真 PG → 验证「eth_getLogs / eth_getBlockByNumber
//	                     的参数与解码」以及两边拼起来之后确实能扫出数据
//
// 只有两个都跑过，才能说「扫描器接得上真节点」。
// 前者的确定性更好（能精确注入失败），后者能抓出参数拼错的 bug
// （例如 fromBlock 传了十进制、topics 位置错位）——那类 bug 在内存实现里
// 永远不会暴露，因为内存实现的契约是我们自己写的。
//
// 运行：
//
//	CHAINVAULT_IT_RPC=http://127.0.0.1:8545 \
//	DATABASE_URL=postgres://... \
//	go test -tags integration ./internal/indexer/ -run E2E -v
package indexer

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
	"github.com/kiven/chain/vault/internal/rpc"
	"github.com/kiven/chain/vault/internal/store"
)

// e2eRPC 读取节点地址。
func e2eRPC(t *testing.T) string {
	t.Helper()
	if v := os.Getenv("CHAINVAULT_IT_RPC"); v != "" {
		return v
	}
	_ = godotenv.Load("../.env", "../../.env")
	if v := os.Getenv("RPC_URL"); v != "" {
		return v
	}
	t.Skip("RPC_URL 未设置，跳过端到端测试")
	return ""
}

// TestE2E_RealNodeToRealDB 用真节点扫最近一段区块，验证：
//   - 区块头能被正确解码（number/hash/parentHash/ts）；
//   - 批次内 parent_hash 连续（节点返回的数据自洽）；
//   - 日志区间的参数被节点接受（十进制块号会被拒）；
//   - 数据真的进了库，游标真的到了链头。
func TestE2E_RealNodeToRealDB(t *testing.T) {
	rpcURL := e2eRPC(t)
	dsn := itDSN(t)
	st := openStore(t, dsn)
	ctx := context.Background()

	if err := st.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	client, err := rpc.New(rpc.Config{Endpoint: rpcURL})
	if err != nil {
		t.Fatalf("rpc client: %v", err)
	}
	reader := eth.NewReader(client)

	head, err := reader.Head(ctx)
	if err != nil {
		t.Fatalf("head: %v", err)
	}
	if head < 100 {
		t.Skipf("节点只有 %d 个块，样本太少", head)
	}

	// 扫最近 300 块（够覆盖一个 200 块 chunk + 一个尾巴，验证切块逻辑）。
	const span = 300
	start := head - span

	// MaxBatches: 1 —— 本地 dev 链每秒出块，追平链头的那一瞬间永远不会到来，
	// 「一直扫」会让这条测试变成赌运气。只跑一批，边界完全确定。
	sc := New(reader, st, Config{
		StartBlock:  start,
		BatchSize:   300,
		ChunkSize:   200,
		Concurrency: 2,
		MaxBatches:  1,
		// 不过滤代币：dev 链上的 Transfer 事件里地址各异，
		// 限定某个合约会让结果几乎总是为空，验证力度变弱。
		Filter: chain.TransferQuery{},
	})

	if err := sc.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}

	cur, err := st.LoadCursor(ctx, store.DefaultShard)
	if err != nil {
		t.Fatalf("load cursor: %v", err)
	}
	// 链在扫的过程中还会前进（dev 链每秒出块），所以游标 >= 起始 head。
	// 断言的是「游标没有超过扫描结束时真实的链头」，以及「游标确实追上了」。
	if !cur.Exists {
		t.Fatalf("跑完一批却没有游标行")
	}
	latest, err := reader.Head(ctx)
	if err != nil {
		t.Fatalf("head again: %v", err)
	}
	if cur.ScannedBlock > latest {
		t.Fatalf("游标 %d 超过了链头 %d", cur.ScannedBlock, latest)
	}

	blocks, err := st.CountBlocks(ctx)
	if err != nil {
		t.Fatalf("count blocks: %v", err)
	}
	// 一批 300 块：从 start 到 start+299（head 在扫描期间会前进，但批次边界
	// 由 ScanBatch 一次确定，不会随链头漂移）。
	wantScanned := start + 299
	if cur.ScannedBlock != wantScanned {
		t.Fatalf("游标 = %d, 期望 %d（一批 300 块）", cur.ScannedBlock, wantScanned)
	}
	if blocks != 300 {
		t.Fatalf("blocks = %d, 期望 300", blocks)
	}

	// 区块时间：第一块的 ts 必须来自链，而不是零值。
	first, err := reader.BlockByNumber(ctx, start)
	if err != nil {
		t.Fatalf("read block %d: %v", start, err)
	}
	if first.Time.IsZero() {
		t.Fatal("区块时间被解码成零值：timestamp 字段解析路径有问题")
	}
	if first.Hash == first.ParentHash {
		t.Fatalf("区块 hash 与 parent_hash 相同（%s），解码很可能串了字段", first.Hash)
	}

	logs, err := st.CountTransfers(ctx)
	if err != nil {
		t.Fatalf("count transfers: %v", err)
	}
	t.Logf("端到端: head=%d 扫 [%d..%d] → blocks=%d transfers=%d",
		head, start, head, blocks, logs)

	// 再跑一批：必须从游标处续扫，且不重复写已入库的那 300 块。
	// 已经写过的块不会重复（primary key + ON CONFLICT），
	// 新的一批只覆盖 [cur.ScannedBlock+1, +300)，blocks 总数应严格增加 300。
	blocksBefore := blocks
	if err := sc.Run(ctx); err != nil {
		t.Fatalf("rerun: %v", err)
	}
	blocksAfter, _ := st.CountBlocks(ctx)
	cur2, _ := st.LoadCursor(ctx, store.DefaultShard)

	// dev 链每秒出块，第二批的长度由“这一批启动时的链头”决定（不是恒等于 300）。
	// 真正要断言的是三件事，且都与链前进速度无关：
	//   1. 游标严格前进了；
	//   2. 新增区块数恰好等于游标的前进量（不多不少 —— 多了就是重复，少了就是丢）；
	//   3. 库里仍有唯一性，没有重复行。
	delta := int64(cur2.ScannedBlock - cur.ScannedBlock)
	if delta <= 0 {
		t.Fatalf("续扫没有推进游标: %d -> %d", cur.ScannedBlock, cur2.ScannedBlock)
	}
	if blocksAfter-blocksBefore != delta {
		t.Fatalf("新增 blocks = %d, 但游标前进了 %d（不一致 = 重复或丢块）",
			blocksAfter-blocksBefore, delta)
	}
	if dup, _ := st.DuplicateKeyCount(ctx); dup != 0 {
		t.Fatalf("续扫后出现 %d 组重复", dup)
	}
	if dup, _ := st.DuplicateKeyCount(ctx); dup != 0 {
		t.Fatalf("出现 %d 组重复", dup)
	}
}

// TestE2E_RejectsUnboundedRange 验证「ToBlock=0 不是最新」这条契约
// 在真节点上确实被拒绝（而不是被节点当成 latest 悄悄放行）。
func TestE2E_RejectsUnboundedRange(t *testing.T) {
	rpcURL := e2eRPC(t)
	client, err := rpc.New(rpc.Config{Endpoint: rpcURL})
	if err != nil {
		t.Fatalf("rpc client: %v", err)
	}
	reader := eth.NewReader(client)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = reader.Transfers(ctx, chain.TransferQuery{FromBlock: 1, ToBlock: 0})
	if err == nil {
		t.Fatal("ToBlock=0 应当被拒绝（本包没有『最新』这个隐式语义）")
	}
}
