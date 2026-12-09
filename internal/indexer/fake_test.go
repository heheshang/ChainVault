package indexer

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"sync"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/store"
)

// ============================================================
// fakeSource：可控的链
// ============================================================

// fakeSource 是一条内存链。测试可以逐块定义转账、注入 head 变化与错误。
type fakeSource struct {
	mu sync.Mutex

	head uint64
	// blocks 按高度存区块头。缺失的高度用 makeBlock 现造（时间戳、哈希可复现）。
	blocks map[uint64]chain.Block
	// transfers 按高度存转账。
	transfers map[uint64][]chain.Transfer

	// forkAt 非零时，>= forkAt 的高度改用另一套哈希（模拟重组）。
	forkAt uint64
	// forkSalt 参与 fork 后的哈希计算。
	forkSalt uint64

	// headErr / blockErr / logsErr 由测试注入。
	headErr  error
	blockErr error
	logsErr  error

	// calls 记录调用次数，用于断言「并发形状」（例如日志请求次数）。
	logsCalls    int
	blockCalls   int
	pendingBlock int
}

func newFakeSource(head uint64) *fakeSource {
	return &fakeSource{
		head:      head,
		blocks:    make(map[uint64]chain.Block),
		transfers: make(map[uint64][]chain.Transfer),
	}
}

// setHead 更新链头（模拟链在前进）。
func (f *fakeSource) setHead(h uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.head = h
}

// fork 模拟重组：>= at 的高度改成不同的哈希。
func (f *fakeSource) fork(at uint64, salt uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forkAt = at
	f.forkSalt = salt
}

// addTransfer 在指定块上追加一条转账。
func (f *fakeSource) addTransfer(t chain.Transfer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.transfers[t.Block] = append(f.transfers[t.Block], t)
}

func (f *fakeSource) Head(ctx context.Context) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.headErr != nil {
		return 0, f.headErr
	}
	return f.head, nil
}

func (f *fakeSource) BlockByNumber(ctx context.Context, n uint64) (chain.Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blockCalls++
	if f.blockErr != nil {
		return chain.Block{}, f.blockErr
	}
	if n > f.head {
		return chain.Block{}, fmt.Errorf("fake: block %d beyond head %d", n, f.head)
	}
	if b, ok := f.blocks[n]; ok {
		return f.applyFork(b), nil
	}
	return f.applyFork(f.makeBlock(n)), nil
}

// BlocksByNumber 实现 indexer.BatchSource。
//
// 测试走批量路径而不是逐块路径，因为生产也走批量 ——
// 只有覆盖同一条路径，测试才能抓住"批量参数拼错/顺序错"这类 bug。
func (f *fakeSource) BlocksByNumber(ctx context.Context, from, to uint64) ([]chain.Block, error) {
	if to < from {
		return nil, fmt.Errorf("fake: from %d > to %d", from, to)
	}
	out := make([]chain.Block, 0, to-from+1)
	for n := from; n <= to; n++ {
		b, err := f.BlockByNumber(ctx, n)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, nil
}

func (f *fakeSource) Transfers(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logsCalls++
	if f.logsErr != nil {
		return nil, f.logsErr
	}
	var out []chain.Transfer
	for n := q.FromBlock; n <= q.ToBlock; n++ {
		out = append(out, f.transfers[n]...)
		if n == ^uint64(0) {
			break
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Block != out[j].Block {
			return out[i].Block < out[j].Block
		}
		return out[i].LogIndex < out[j].LogIndex
	})
	return out, nil
}

// makeBlock 造一个确定性的区块头：哈希由高度（与 forkSalt）决定。
func (f *fakeSource) makeBlock(n uint64) chain.Block {
	blk := chain.Block{
		Number: n,
		Hash:   hashOf(fmt.Sprintf("h-%d-%d", n, f.forkSalt)),
	}
	if n > 0 {
		blk.ParentHash = hashOf(fmt.Sprintf("h-%d-%d", n-1, f.forkSalt))
	} else {
		blk.ParentHash = hashOf("genesis-parent")
	}
	blk.Time = fakeTime(n)
	return blk
}

// applyFork 把 >= forkAt 的区块换成 fork 后的哈希（只影响哈希链，不影响数据）。
func (f *fakeSource) applyFork(b chain.Block) chain.Block {
	if f.forkAt == 0 || b.Number < f.forkAt {
		return b
	}
	salt := f.forkSalt
	b.Hash = hashOf(fmt.Sprintf("h-%d-%d", b.Number, salt))
	if b.Number > 0 {
		if b.Number-1 >= f.forkAt {
			b.ParentHash = hashOf(fmt.Sprintf("h-%d-%d", b.Number-1, salt))
		} else {
			b.ParentHash = hashOf(fmt.Sprintf("h-%d-%d", b.Number-1, f.forkSalt))
		}
	}
	return b
}

// ============================================================
// memStore：内存版 CursorStore（语义与 PG 版一致）
// ============================================================

// memStore 复刻 store.Store 的事务语义：
//
//	ApplyBatch 要么「区块 + 转账 + 游标」全部生效，要么全部不生效。
//	重复写入幂等（同一 (tx_hash, log_index) 只留一条）；
//	游标严格单调。
//
// 它存在的意义是让「崩溃时刻」的验证变得可枚举：
// 可以精确地在「写入完成、提交之前」注入失败，这在真 PG 上做不到。
type memStore struct {
	mu sync.Mutex

	cursor map[string]store.Cursor

	// blocks / key → 唯一
	blockSet map[uint64]chain.Block
	// transferSet 以 txHash+":"+logIndex 为键去重
	transferSet map[string]chain.Transfer

	// applyErr 注入「事务失败」（模拟 DB 错误）。
	applyErr error
	// failAfterWrite 为 true 时，模拟「数据已写、事务未提交就失败」：
	// 内部状态不被修改，applyErr 被返回。
	failAfterWrite bool

	// applies 记录成功提交的批次数。
	applies int
}

func newMemStore() *memStore {
	return &memStore{
		cursor:      make(map[string]store.Cursor),
		blockSet:    make(map[uint64]chain.Block),
		transferSet: make(map[string]chain.Transfer),
	}
}

func (m *memStore) LoadCursor(ctx context.Context, shard string) (store.Cursor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.cursor[shard]
	if !ok {
		return store.Cursor{Shard: shard}, nil
	}
	c.Exists = true
	return c, nil
}

func (m *memStore) HasBlock(ctx context.Context, number uint64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.blockSet[number]
	return ok, nil
}

// reset 清空数据与游标（等价于 TRUNCATE transfers, blocks, scan_cursor）。
func (m *memStore) reset(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.blockSet = make(map[uint64]chain.Block)
	m.transferSet = make(map[string]chain.Transfer)
	m.cursor = make(map[string]store.Cursor)
	return nil
}

func (m *memStore) ApplyBatch(ctx context.Context, b store.Batch) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.applyErr != nil {
		return m.applyErr
	}
	if m.failAfterWrite {
		// 关键模拟：先把数据写进"草稿"，再失败 —— 验证调用方看到的最终状态
		// 里没有任何痕迹（真 PG 靠 ROLLBACK 做到同样的事）。
		return fmt.Errorf("memstore: simulated failure after write")
	}

	// 事务内的三个动作，全部在最后一起生效。
	blocks := make(map[uint64]chain.Block, len(b.Blocks))
	for _, blk := range b.Blocks {
		blocks[blk.Number] = blk
	}

	// 外键语义：转账引用的区块必须在「本次写入之后」存在。
	// PG 版靠 FK 强制，这里显式检查，语义等价。
	exist := func(n uint64) bool {
		if _, ok := blocks[n]; ok {
			return true
		}
		_, ok := m.blockSet[n]
		return ok
	}
	added := make(map[string]chain.Transfer)
	for block, list := range b.Transfers {
		if !exist(block) {
			return fmt.Errorf("memstore: transfers reference missing block %d (fk violation)", block)
		}
		for _, t := range list {
			key := transferKey(t)
			if _, dup := m.transferSet[key]; dup {
				continue
			}
			if _, dup := added[key]; dup {
				continue
			}
			added[key] = t
		}
	}

	// commit
	for n, blk := range blocks {
		if _, ok := m.blockSet[n]; !ok {
			m.blockSet[n] = blk
		}
	}
	for key, t := range added {
		m.transferSet[key] = t
	}

	shard := b.Shard
	if shard == "" {
		shard = store.DefaultShard
	}
	c := m.cursor[shard]
	if b.ScannedBlock > c.ScannedBlock {
		c.ScannedBlock = b.ScannedBlock
	}
	if b.ConfirmedBlock > c.ConfirmedBlock {
		c.ConfirmedBlock = b.ConfirmedBlock
	}
	c.Shard = shard
	c.Exists = true
	m.cursor[shard] = c
	m.applies++
	return nil
}

func transferKey(t chain.Transfer) string {
	return fmt.Sprintf("%s:%d", t.TxHash, t.LogIndex)
}

// hashOf 造一个确定性的 32 字节十六进制哈希（测试用，不是真 keccak）。
func hashOf(s string) chain.Hash {
	var h [32]byte
	for i, c := range []byte(s) {
		h[i%32] ^= c
		h[(i*7+3)%32] = h[(i*7+3)%32]*31 + c
	}
	return chain.Hash(fmt.Sprintf("0x%x", h))
}

// fakeTime 造一个确定性的区块时间（高度每前进 1 块 + 12 秒）。
func fakeTime(n uint64) time.Time {
	return time.Unix(1700000000+int64(n)*12, 0).UTC()
}

// bigInt 是测试里造金额的小工具。
func bigInt(n int64) *big.Int {
	return new(big.Int).SetInt64(n)
}

// snapshot 返回当前已提交状态的计数（测试断言用）。
func (m *memStore) snapshot(shard string) (blocks int, transfers int, cursor store.Cursor) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.blockSet), len(m.transferSet), m.cursor[shard]
}
