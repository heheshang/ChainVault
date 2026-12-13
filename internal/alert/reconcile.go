package alert

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// 本文件把状态机接到链上：定期问「我发出去的那条告警，现在确认到哪一步了」。
//
// # 为什么确认数不能靠推送
//
// eth_subscribe 只在「有新日志」时推送，而「又过了一个块」这件事
// 对某个特定过滤条件来说没有任何日志可推。要推进确认数只有两条路：
// 订阅 newHeads（每个块都推一次，但需要另一条 WS 订阅且重组时仍要自己判），
// 或定期轮询链头。这里选轮询：它是幂等的、断了重来即可，
// 而确认推进本来就有分钟级的容忍度。
//
// # 重组判据
//
// 「高度还在」不代表「我们的转账还在」。必须比哈希：
// 告警入库时记下 block_number + block_hash，之后每次对账都核对
// 「该高度当前的哈希是否还是我记下的那个」。不等即撤回。

// ChainView 是对账需要的链能力（由 eth.Reader 适配）。
type ChainView interface {
	// Head 返回链头高度。
	Head(ctx context.Context) (uint64, error)
	// BlockHashAt 返回指定高度在当前主链上的哈希。
	BlockHashAt(ctx context.Context, number uint64) (string, error)
}

// ConfirmStore 是对账需要的存储能力（PgRepo 满足）。
type ConfirmStore interface {
	Repo
	// Advanceable 返回还能继续推进的告警：CONFIRMING（等确认数）
	// 与 CONFIRMED（等 finality）。终态不会出现在这里。
	Advanceable(ctx context.Context, limit int) ([]Alert, error)
}

// Reconciler 定期把「待确认」告警推到 CONFIRMED / FINALIZED / REORGED。
type Reconciler struct {
	store  ConfirmStore
	chain  ChainView
	m      *Machine
	log    *slog.Logger
	batch  int
	maxLag uint64
}

// ReconcilerConfig 是对账参数。
type ReconcilerConfig struct {
	// Batch 是每轮最多处理多少条（默认 200）。
	Batch int
	// Finality 是「多少确认算最终确定」（默认 64）。
	//
	// 与 Machine 的 MaxConfirm 分工：MaxConfirm 决定 CONFIRMED（可以发告警），
	// Finality 决定 FINALIZED（可以归档）。后者要等得久得多。
	Finality uint64
	// Logger 可选。
	Logger *slog.Logger
}

// NewReconciler 构造对账器。
func NewReconciler(store ConfirmStore, chain ChainView, m *Machine, cfg ReconcilerConfig) *Reconciler {
	if cfg.Batch <= 0 {
		cfg.Batch = 200
	}
	if cfg.Finality == 0 {
		cfg.Finality = 64
	}
	return &Reconciler{store: store, chain: chain, m: m, log: cfg.Logger, batch: cfg.Batch, maxLag: cfg.Finality}
}

// Run 每隔 interval 对账一次，直到 ctx 取消。
func (r *Reconciler) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.Once(ctx); err != nil && ctx.Err() == nil {
				r.logErr("alert reconcile failed", err)
			}
		}
	}
}

// Once 跑一轮对账。
func (r *Reconciler) Once(ctx context.Context) error {
	pending, err := r.store.Advanceable(ctx, r.batch)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		return nil
	}
	head, err := r.chain.Head(ctx)
	if err != nil {
		// 链读不到就整轮跳过：拿不到 head 时推进任何一条都是在猜。
		return fmt.Errorf("reconcile head: %w", err)
	}

	for _, a := range pending {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := r.reconcileOne(ctx, a, head); err != nil {
			// 单条失败不影响其余：一条坏掉的告警不该让对账整体停摆。
			r.logErr("reconcile alert", err, "dedup_key", a.DedupKey)
		}
	}
	return nil
}

// reconcileOne 推进（或撤回）一条告警。
func (r *Reconciler) reconcileOne(ctx context.Context, a Alert, head uint64) error {
	// 1. 先判重组：高度上的块换了，这条告警就是错的，确认数再多也没意义。
	if a.BlockHash != "" {
		cur, err := r.chain.BlockHashAt(ctx, a.BlockNumber)
		if err != nil {
			// 读不到块（节点回退 / 尚未同步）：这一轮不推进，下一轮再看。
			return nil
		}
		if cur != "" && !equalHash(cur, a.BlockHash) {
			_, err := r.m.OnReorg(ctx, a.DedupKey,
				fmt.Sprintf("block %d hash changed (%s -> %s)", a.BlockNumber, a.BlockHash, cur))
			return err
		}
	}

	if head < a.BlockNumber {
		return nil
	}
	confs := head - a.BlockNumber + 1

	// 2. 已 CONFIRMED 的只等 finality；还没确认的先过确认阈值。
	if a.State == StateConfirmed {
		if confs >= r.maxLag {
			_, err := r.m.OnFinalized(ctx, a.DedupKey)
			return err
		}
		return nil
	}
	if confs < confirmationTarget(r.m) {
		return nil
	}
	_, err := r.m.OnConfirmation(ctx, a.DedupKey, confs)
	return err
}

// confirmationTarget 读状态机的确认阈值（同一份配置，避免两处漂移）。
func confirmationTarget(m *Machine) uint64 { return m.opts.MaxConfirm }

// equalHash 比较两个十六进制哈希（大小写无关）。
func equalHash(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'F' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'F' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func (r *Reconciler) logErr(msg string, err error, args ...any) {
	if r.log == nil {
		return
	}
	args = append(args, "err", err.Error())
	r.log.Error(msg, args...)
}
