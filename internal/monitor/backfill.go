// Package monitor 的补扫部分：订阅负责「现在」，补扫负责「过去」。
//
// 订阅（eth_subscribe）是实时推送，延迟低，但断流期间的事件永远丢失；
// 扫描（eth_getLogs）有延迟、占配额，却能覆盖订阅的盲区（重连窗口、节点重启）。
// 两者用同一个去重键汇入同一条事件流，才能做到不丢不重。
package monitor

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/kiven/chain/vault/internal/chain"
)

// DedupKey 是去重键：txHash + logIndex。
//
// 一笔交易可以发出多条 Transfer 日志（批量转账、合约内循环），
// 只用 txHash 去重会把它们压成一条，金额直接少算。
type DedupKey string

// MakeDedupKey 由 TxHash 与 logIndex 生成去重键。
func MakeDedupKey(txHash chain.Hash, logIndex uint32) DedupKey {
	return DedupKey(string(chain.Hash(txHash).Normalized()) + ":" + strconv.FormatUint(uint64(logIndex), 10))
}

// DefaultDedupCapacity 是去重表默认容量。
//
// 去重表只用于覆盖「订阅与补扫重叠的那一小段窗口」，不需要保存全量历史：
// 一个 8 万条的窗口足以覆盖任何一次合理的重连补扫。
const DefaultDedupCapacity = 1 << 17

// dedupSet 是有容量上限的去重表（先进先出淘汰）。
//
// 为什么必须有上限：补扫与订阅是长驻进程，无上限的 map 就是内存泄漏。
// 淘汰顺序用插入顺序即可 —— 被淘汰的键一定是最老的，而最老的事件
// 早已超出任何补扫窗口。
type dedupSet struct {
	mu   sync.Mutex
	cap  int
	keys map[DedupKey]struct{}
	ring []DedupKey
	next int
}

func newDedupSet(capacity int) *dedupSet {
	if capacity <= 0 {
		capacity = DefaultDedupCapacity
	}
	return &dedupSet{
		cap:  capacity,
		keys: make(map[DedupKey]struct{}, capacity),
		ring: make([]DedupKey, 0, capacity),
	}
}

// Seen 返回 true 表示该键已在集合里（重复）；否则记录并返回 false。
func (d *dedupSet) Seen(key DedupKey) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.keys[key]; ok {
		return true
	}
	if len(d.ring) < d.cap {
		d.ring = append(d.ring, key)
	} else {
		old := d.ring[d.next]
		delete(d.keys, old)
		d.ring[d.next] = key
		d.next = (d.next + 1) % d.cap
	}
	d.keys[key] = struct{}{}
	return false
}

// Len 返回当前记录的去重键数量。
func (d *dedupSet) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.keys)
}

// BackfillConfig 是补扫器配置。
type BackfillConfig struct {
	// MaxRange 是单次 eth_getLogs 区间上限（防一次拉太多被限流）。0 → 1000。
	MaxRange uint64
	// DedupCapacity 是去重表容量。0 → DefaultDedupCapacity。
	DedupCapacity int
}

// BackfillSource 是补扫需要的链能力（只有两件事：链头与区间日志）。
//
// 刻意不用 chain.Client：补扫不需要 Balance，也不需要订阅。
// 接口越小，测试桩越简单，也越不容易在换实现时被迫写空方法。
type BackfillSource interface {
	// Head 返回当前链的最新区块高度。
	Head(ctx context.Context) (uint64, error)
	// Transfers 返回区间内符合筛选条件的转账。
	Transfers(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error)
}

// Backfiller 记录「已处理到的最新区块」并提供补扫能力。
type Backfiller struct {
	mu            sync.Mutex
	lastProcessed uint64

	client BackfillSource
	cfg    BackfillConfig
	dedup  *dedupSet
}

// NewBackfiller 创建补扫器。
func NewBackfiller(client BackfillSource, cfg BackfillConfig) *Backfiller {
	if cfg.MaxRange == 0 {
		cfg.MaxRange = 1000
	}
	return &Backfiller{
		client: client,
		cfg:    cfg,
		dedup:  newDedupSet(cfg.DedupCapacity),
	}
}

// LastProcessed 返回已处理到的最新区块号。
func (b *Backfiller) LastProcessed() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastProcessed
}

// SetLastProcessed 更新已处理的最新区块（单调递增）。
func (b *Backfiller) SetLastProcessed(block uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if block > b.lastProcessed {
		b.lastProcessed = block
	}
}

// MarkSeen 把一条实时事件登记进去重表，返回 true 表示重复（应当丢弃）。
//
// 订阅侧必须先调用它再投递事件，否则补扫窗口内的重叠事件会被处理两次。
func (b *Backfiller) MarkSeen(t chain.Transfer) bool {
	return b.dedup.Seen(MakeDedupKey(t.TxHash, t.LogIndex))
}

// Backfill 用 eth_getLogs 补 [lastProcessed+1, head] 区间。
//
// 返回补扫到的转账（已去重、按块升序），并把游标推进到 head。
// 区间按 MaxRange 分片，避免一次请求过大被节点拒绝。
func (b *Backfiller) Backfill(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error) {
	latest, err := b.client.Head(ctx)
	if err != nil {
		return nil, fmt.Errorf("monitor: backfill head: %w", err)
	}

	from := b.LastProcessed() + 1
	if from > latest {
		return nil, nil
	}

	var result []chain.Transfer
	for start := from; start <= latest; {
		end := start + b.cfg.MaxRange - 1
		if end > latest || end < start {
			end = latest
		}
		page := q
		page.FromBlock = start
		page.ToBlock = end

		transfers, err := b.client.Transfers(ctx, page)
		if err != nil {
			// 不推进游标：下次从同一个 start 重来，已处理的部分靠去重表挡掉。
			return result, fmt.Errorf("monitor: backfill [%d..%d]: %w", start, end, err)
		}
		for _, t := range transfers {
			if b.MarkSeen(t) {
				continue
			}
			result = append(result, t)
		}
		// 每片成功就推进游标，长区间中途失败不必从头重扫。
		b.SetLastProcessed(end)
		start = end + 1
	}
	return result, nil
}
