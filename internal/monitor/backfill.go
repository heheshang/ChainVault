// Package monitor 提供链上监控的 backfill 逻辑（T7.3 / T9.2）。
//
// # 这个包负责什么
//
// internal/chain/eth 负责「拿到事件」，internal/monitor 负责「编排监听 + 判定 + 补扫」。
// backfill.go 是 T7.3 的产出：记录"已处理到的最新区块"，重连后自动用
// eth_getLogs 补 [lastProcessed+1, latest] 区间，与订阅做去重。
//
// # 为什么"订阅为主、扫描兜底"是两条腿，而不是二选一
//
//  1. 订阅（eth_subscribe）是实时流：延迟低、推送主动，是"主腿"——正常情况下
//     所有新事件都经它到达，用户体验好。
//  2. 扫描（eth_getLogs）是主动拉取：有延迟、占 RPC 配额，但能覆盖订阅盲区——
//     重连窗口、WS 断流、节点重启、订阅漏发的事件，全靠它补齐。
//
// 单选订阅：必留盲区（断流期间的事件永远丢失）。
// 单选扫描：延迟高、RPC 压力大、无法做到实时，且轮询间隔内仍可能漏掉短链重组。
//
// 两条腿分工：订阅负责"现在"，扫描负责"过去"；去重键把两条来路汇成同一条
// 事件流，保证不丢不重。
package monitor

import (
	"context"
	"sync"

	"github.com/kiven/chain/vault/internal/chain"
)

// ============================================================
// 去重键
// ============================================================

// DedupKey 是去重键：txHash + logIndex。
//
// 订阅与补扫两条来路写同一个 key，保证同一条链上日志只被处理一次。
type DedupKey string

// MakeDedupKey 由 TxHash 与 logIndex 生成去重键。
func MakeDedupKey(txHash chain.Hash, logIndex uint64) DedupKey {
	return DedupKey(string(txHash) + ":" + itoa(logIndex))
}

// itoa 是 uint64 -> string 的小工具（避免 import strconv 之外的依赖）。
func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// ============================================================
// Backfiller
// ============================================================

// BackfillConfig 是补扫器的配置。
type BackfillConfig struct {
	// MaxRange 是单次补扫区间上限（防一次拉太多被限流）。
	//
	// 0 表示使用默认值 1000。
	MaxRange uint64
}

// Backfiller 记录"已处理到的最新区块"，并提供补扫能力。
type Backfiller struct {
	mu            sync.Mutex
	lastProcessed uint64

	client chain.Client
	cfg    BackfillConfig
	dedup  map[DedupKey]struct{}
}

// NewBackfiller 创建一个 Backfiller。
func NewBackfiller(client chain.Client, cfg BackfillConfig) *Backfiller {
	if cfg.MaxRange == 0 {
		cfg.MaxRange = 1000
	}
	return &Backfiller{
		client: client,
		cfg:    cfg,
		dedup:  make(map[DedupKey]struct{}),
	}
}

// LastProcessed 返回已处理到的最新区块号。
func (b *Backfiller) LastProcessed() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastProcessed
}

// SetLastProcessed 更新已处理到的最新区块号（单调递增）。
func (b *Backfiller) SetLastProcessed(block uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if block > b.lastProcessed {
		b.lastProcessed = block
	}
}

// Dedup 返回 true 表示该键已存在（重复），false 表示首次见到。
func (b *Backfiller) Dedup(key DedupKey) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.dedup[key]; ok {
		return true
	}
	b.dedup[key] = struct{}{}
	return false
}

// Backfill 用 eth_getLogs 补 [lastProcessed+1, latest] 区间。
//
// 返回补扫到的转账（已去重），并更新 lastProcessed。
// 区间按 MaxRange 分片，避免一次拉太多被限流。
func (b *Backfiller) Backfill(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error) {
	latest, err := b.client.Head(ctx)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	from := b.lastProcessed + 1
	b.mu.Unlock()

	if from > latest {
		return nil, nil
	}

	var result []chain.Transfer
	for start := from; start <= latest; {
		end := start + b.cfg.MaxRange - 1
		if end > latest {
			end = latest
		}
		qq := q
		qq.FromBlock = start
		qq.ToBlock = end
		transfers, err := b.client.Transfers(ctx, qq)
		if err != nil {
			return nil, err
		}
		for _, t := range transfers {
			key := MakeDedupKey(t.TxHash, 0)
			if b.Dedup(key) {
				continue
			}
			result = append(result, t)
		}
		start = end + 1
	}

	b.SetLastProcessed(latest)
	return result, nil
}
