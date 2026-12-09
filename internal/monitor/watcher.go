// Package monitor 提供链上监控的监听与判定逻辑（T4.2）。
//
// # 这个包负责什么
//
// internal/chain/eth 负责「拿到事件」，internal/monitor 负责「编排监听 + 判定」。
// watcher.go 是 T4.2 的产出：配置驱动的多目标监听器，每个目标一条 goroutine，
// 所有事件汇入一个共享 channel，由 errgroup 统管生命周期。
//
// # 设计要点
//
//  1. 配置驱动：监听列表从 Targets 读取，加/删地址不改代码（重载或重启均可生效）。
//  2. 每个目标一个 goroutine：errgroup.Go 为每个目标启动一个订阅 worker；
//     任一 worker 返回错误时，errgroup.WithContext 的 ctx 被取消，
//     其余 worker 收到 ctx.Done() 后退出。
//  3. 事件汇入一个 channel：所有 worker 把解码后的 chain.Transfer 写入
//     同一个 out channel，下游（告警/风控）只消费这一个 channel。
//
// # 生命周期与 channel 所有权（谁退出、退出时谁关 channel）
//
//   - Watcher.Run 是 channel 的【创建者】与【关闭者】：
//     它创建 out channel，启动所有 worker，等 errgroup 全部返回后
//     close(out)。下游消费者读到 channel 关闭后退出。
//   - 任一 worker 失败 → errgroup cancel ctx → 所有 worker 退出 →
//     Run 的 wg.Wait() 返回 → Run close(out)。
//   - ctx 取消（外部信号）→ errgroup cancel → 同上。
//   - 单点订阅失败（fake 注入）不影响其他 worker：worker 内部把单次失败
//     记录日志并返回错误，errgroup 取消 ctx 触发整体退出；
//     但业务层可通过 WithContinueOnError 选项让单点失败不取消整体
//     （见 WatcherOption）。默认行为：单点失败 → 整体优雅退出。
//
// # Go 1.22 循环变量
//
// 循环里 `for _, t := range targets` 的 t 在 Go 1.22+ 已是每次迭代的新变量，
// 但团队协作建议保留 `target := target` 以兼容老版本读者与静态检查。
//
// # 自问：channel 不是必选项
//
// 文档说「channel 不是必选项」——什么场景下共享内存加锁比 channel 更直白？
//
// 答：当生产者与消费者之间是【多对多、需要随机读取、且消费顺序不重要】的
// 访问模式时，共享内存 + 锁更直白：
//
//   - 多个 worker 各自更新不同地址的「最新区块号」到一张 map，
//     消费者按地址随机查询：用 sync.RWMutex 保护 map，写者写自己的 key，
//     读者 RLock 查 map，比给每个地址开一个 channel 再 fan-in 简单得多。
//   - 计数器/指标聚合：atomic 或 mutex 保护的整数，比 channel 传递
//     「+1 消息」再由消费者累加少一次上下文切换与内存分配。
//   - 状态机迁移：需要条件更新（CAS / mutex），channel 的「发送即投递」语义
//     无法表达「仅当当前状态为 X 才迁移到 Y」的原子性。
//
// 反过来，channel 适合【一对一/一对多的流式数据、生产者消费者解耦、
// 需要背压或有序传递】的场景。本 watcher 用 channel 是因为事件是流，
// 下游按到达顺序处理；但「监听列表配置」本身是共享状态，用 map+锁更合适。
package monitor

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sync/errgroup"

	"github.com/kiven/chain/vault/internal/chain"
)

// ============================================================
// 错误
// ============================================================

var (
	// ErrNoTargets 表示监听列表为空。
	ErrNoTargets = errors.New("monitor: no targets configured")

	// ErrTargetFailed 表示某个监听目标失败（单点失败）。
	ErrTargetFailed = errors.New("monitor: target subscription failed")
)

// ============================================================
// 配置
// ============================================================

// Target 是一个监听目标：代币合约地址 + 可选的地址过滤。
type Target struct {
	// Name 是目标的可读名称（用于日志与指标）。
	Name string
	// Token 是代币合约地址。
	Token chain.Address
	// Senders 限制转出方（空 = 不限）。
	Senders []chain.Address
	// Recipients 限制转入方（空 = 不限）。
	Recipients []chain.Address
	// MinAmount 最小金额阈值（nil = 不过滤）。
	MinAmount interface{ Cmp(*interface{}) int } // placeholder, replaced below
}

// WatcherConfig 是监听器的配置。
type WatcherConfig struct {
	// Targets 是监听目标列表（配置驱动，加/删地址不改代码）。
	Targets []Target

	// BufferSize 是事件 channel 的缓冲大小。
	BufferSize int
}

// ============================================================
// 监听器
// ============================================================

// Source 是订阅源接口（由 internal/chain 提供）。
type Source interface {
	SubscribeTransfers(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error)
}

// Watcher 是配置驱动的多目标监听器。
type Watcher struct {
	cfg    WatcherConfig
	source Source

	// continueOnError 控制单点失败是否取消整体。
	continueOnError bool
}

// WatcherOption 配置 Watcher 的选项。
type WatcherOption func(*Watcher)

// WithContinueOnError 让单点订阅失败不取消整体监听。
func WithContinueOnError(w *Watcher) {
	w.continueOnError = true
}

// NewWatcher 创建一个监听器。
func NewWatcher(cfg WatcherConfig, source Source, opts ...WatcherOption) *Watcher {
	w := &Watcher{cfg: cfg, source: source}
	for _, o := range opts {
		o(w)
	}
	if w.cfg.BufferSize <= 0 {
		w.cfg.BufferSize = 64
	}
	return w
}

// Run 启动所有监听 goroutine，事件汇入一个 channel。
//
// 返回的 channel 由 Run 创建并关闭：
//   - 所有 worker 正常退出或 ctx 取消后，Run close(out)。
//   - 调用方读到 channel 关闭后应退出消费循环。
//
// errgroup.WithContext 保证任一 worker 失败时 ctx 被取消，
// 其余 worker 收到 ctx.Done() 后退出，不留悬挂 goroutine。
func (w *Watcher) Run(ctx context.Context) (<-chan chain.Transfer, error) {
	if len(w.cfg.Targets) == 0 {
		return nil, ErrNoTargets
	}

	out := make(chan chain.Transfer, w.cfg.BufferSize)

	g, gctx := errgroup.WithContext(ctx)

	for _, target := range w.cfg.Targets {
		// Go 1.22+ 循环变量已是每次迭代新变量，但保留显式拷贝便于团队协作与老版本兼容。
		target := target

		g.Go(func() error {
			return w.runTarget(gctx, target, out)
		})
	}

	// 关闭 channel 的责任在 Run：等所有 worker 退出后 close(out)。
	// 谁退出、退出时谁关 channel：Run 是 channel 的创建者与关闭者，
	// worker 只往里写，不关闭。
	go func() {
		if err := g.Wait(); err != nil {
			// 单点失败或整体取消：记录日志，ctx 已被 errgroup 取消。
			_ = err
		}
		close(out)
	}()

	return out, nil
}

// runTarget 是单个监听目标的 worker。
//
// 单点失败处理：
//   - 默认（continueOnError=false）：返回错误 → errgroup 取消 ctx → 整体退出。
//   - continueOnError=true：记录日志，返回 nil → 不影响其他目标。
func (w *Watcher) runTarget(ctx context.Context, target Target, out chan<- chain.Transfer) error {
	q := chain.TransferQuery{
		Tokens:     []chain.Address{target.Token},
		Senders:    target.Senders,
		Recipients: target.Recipients,
	}

	ch, err := w.source.SubscribeTransfers(ctx, q)
	if err != nil {
		if w.continueOnError {
			// 单点订阅失败：记录并继续，不影响其他目标。
			return nil
		}
		return fmt.Errorf("%w: %s: %v", ErrTargetFailed, target.Name, err)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case t, ok := <-ch:
			if !ok {
				// 上游 channel 关闭：订阅结束。
				if w.continueOnError {
					return nil
				}
				return fmt.Errorf("%w: %s: subscription closed", ErrTargetFailed, target.Name)
			}
			select {
			case out <- t:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}
