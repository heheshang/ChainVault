// Package monitor 编排「订阅 → 判定 → 告警」这条实时链路。
//
// 分工：internal/chain/eth 只负责拿到事件（协议语义），本包负责判断一个事件
// 是否值得惊动人（业务语义：阈值、目标匹配、去重、补扫）。
//
// 只依赖 chain.Client 这一个窄接口，因此测试不需要节点，换链也不需要改判据。
package monitor

import (
	"context"
	"errors"
	"log/slog"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
)

// 监听相关错误。
var (
	// ErrNoTargets 表示监听列表为空。
	ErrNoTargets = errors.New("monitor: no targets configured")
)

// Target 是一个监听目标：代币合约 + 可选的地址与金额过滤。
type Target struct {
	// Name 是目标的可读名称（日志与指标标签）。
	Name string
	// Token 是代币合约地址（零值 = 不限定合约，即全链 Transfer）。
	Token chain.Address
	// Senders 限制转出方（空 = 不限）。
	Senders []chain.Address
	// Recipients 限制转入方（空 = 不限）。
	Recipients []chain.Address
	// MinAmount 是最小金额阈值，单位是代币最小单位整数（nil = 不过滤）。
	//
	// 必须已按 decimals 换算，换算入口是 ThresholdFromTokens。
	// 直接填「100000」会把 0.1 个 USDT 当大额。
	MinAmount *big.Int
}

// Validate 检查目标配置是否自洽。
func (t Target) Validate() error {
	if t.Name == "" {
		return errors.New("monitor: target name is required")
	}
	return ValidateThreshold(t.MinAmount)
}

// query 把目标翻译成链侧查询条件。
func (t Target) query() chain.TransferQuery {
	q := chain.TransferQuery{
		Senders:    t.Senders,
		Recipients: t.Recipients,
		MinAmount:  t.MinAmount,
	}
	if !t.Token.IsZero() {
		q.Tokens = []chain.Address{t.Token}
	}
	return q
}

// equal 报告两个目标是否等价（参数没变就不必重启订阅）。
//
// 不能用 ==：MinAmount 是指针，地址是切片。
func (t Target) equal(o Target) bool {
	if t.Name != o.Name || t.Token != o.Token {
		return false
	}
	if !sameAddresses(t.Senders, o.Senders) || !sameAddresses(t.Recipients, o.Recipients) {
		return false
	}
	switch {
	case t.MinAmount == nil || o.MinAmount == nil:
		return t.MinAmount == o.MinAmount
	default:
		return t.MinAmount.Cmp(o.MinAmount) == 0
	}
}

func sameAddresses(a, b []chain.Address) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Event 是命中某个监听目标的一笔转账。
//
// 带上 Target 是因为下游（告警正文、指标标签）必须能回答「哪个目标报的」。
type Event struct {
	Target   string
	Transfer chain.Transfer
}

// Source 是订阅源（由 internal/chain/eth.Subscriber 满足）。
type Source interface {
	SubscribeTransfers(ctx context.Context, q chain.TransferQuery) (<-chan chain.Transfer, error)
}

// WatcherConfig 是监听器配置。
type WatcherConfig struct {
	// Targets 是监听目标列表（配置驱动：加删地址不改代码）。
	Targets []Target
	// BufferSize 是事件 channel 的缓冲大小（默认 64）。
	BufferSize int
	// BaseBackoff 是单个目标重订阅的退避基数（默认 500ms）。
	BaseBackoff time.Duration
	// MaxBackoff 是退避上限（默认 30s）。
	MaxBackoff time.Duration
	// MaxRetries 是单个目标连续失败多少次后放弃（0 = 一直重试）。
	MaxRetries int
	// CatchUp 在订阅断开后、重订阅之前被调用，用于补齐断线期间的区间。
	//
	// from 是该目标最后一条已转发事件的区块高度（还没有事件时为 0）。
	// 返回的转账会作为普通事件进入事件流；与实时流重复的部分
	// 由下游的去重键（告警 dedup_key）吸收，这里不做二次去重。
	// 返回错误只记日志：补扫失败不应阻止重订阅。
	CatchUp func(ctx context.Context, t Target, from uint64) ([]chain.Transfer, error)
	// Logger 可选。
	Logger *slog.Logger
}

func (c WatcherConfig) withDefaults() WatcherConfig {
	if c.BufferSize <= 0 {
		c.BufferSize = 64
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = 500 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 30 * time.Second
	}
	return c
}

// Watcher 是配置驱动的多目标监听器。
//
// 目标集合可以在运行时变更（Reload）：每个目标有自己的 worker 与取消函数，
// 新增的目标起一个新 worker，被删除的目标取消自己的 worker，未变化的目标
// 完全不受影响（不会因为一次 reload 断掉正在工作的订阅）。
type Watcher struct {
	cfg    WatcherConfig
	source Source
	log    *slog.Logger

	// active 是当前仍在工作的目标数（指标与健康检查用）。
	active atomic.Int64

	mu      sync.Mutex
	wg      sync.WaitGroup
	targets map[string]Target        // 当前目标（按 Name）
	workers map[string]*targetWorker // 当前 worker（按 Name）
	root    context.Context          // Run 的 ctx，Reload 用它派生 worker
	out     chan<- Event
	running bool
}

// targetWorker 是一个目标 worker 的生命周期句柄。
type targetWorker struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// NewWatcher 创建监听器。
func NewWatcher(cfg WatcherConfig, source Source) *Watcher {
	cfg = cfg.withDefaults()
	w := &Watcher{
		cfg:     cfg,
		source:  source,
		log:     cfg.Logger,
		targets: map[string]Target{},
		workers: map[string]*targetWorker{},
	}
	for _, t := range cfg.Targets {
		w.targets[t.Name] = t
	}
	return w
}

// Validate 校验全部目标（启动自检：避免带着错配置跑一晚上什么都没监听）。
func (w *Watcher) Validate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.targets) == 0 {
		return ErrNoTargets
	}
	for _, t := range w.targets {
		if err := t.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// ActiveTargets 返回仍在工作的目标数。
//
// 掉到 0 而进程还活着，说明全部目标的订阅都放弃了 —— 这必须告警。
func (w *Watcher) ActiveTargets() int {
	return int(w.active.Load())
}

// Run 启动所有监听 worker，事件汇入一个 channel。
//
// channel 的所有权：Run 创建、Run 关闭。调用方读到关闭即表示所有 worker 已退出。
//
// 单个目标的订阅失败或断流不会波及别的目标：它在目标内部退避重试
// （见 runTarget）。一个合约地址配错不该让全部监听停摆。
func (w *Watcher) Run(ctx context.Context) (<-chan Event, error) {
	if err := w.Validate(); err != nil {
		return nil, err
	}

	out := make(chan Event, w.cfg.BufferSize)

	w.mu.Lock()
	w.root = ctx
	w.out = out
	w.running = true
	for name, t := range w.targets {
		w.startLocked(name, t)
	}
	w.mu.Unlock()

	// ctx 结束时取消全部 worker，等它们全部退出后关闭 out。
	//
	// 顺序很关键：先在锁内置 running=false（Reload 之后不再起新 worker），
	// 再在锁外等 wg。被 Reload 删除但仍在退出的 worker 也计入 wg，
	// 因此 close(out) 时不可能还有人在向它发送。
	go func() {
		<-ctx.Done()
		w.mu.Lock()
		w.running = false
		for _, wk := range w.workers {
			wk.cancel()
		}
		w.mu.Unlock()

		w.wg.Wait()
		close(out)
	}()
	return out, nil
}

// Reload 用新目标集合替换当前配置。
//
// 按 Name 做增量：新增的启动，删除的取消，同名同参数的保持不动。
// 返回新增 / 删除 / 保留的数量，便于日志观察。
func (w *Watcher) Reload(targets []Target) (added, removed, kept int, err error) {
	next := make(map[string]Target, len(targets))
	for _, t := range targets {
		if err := t.Validate(); err != nil {
			return 0, 0, 0, err
		}
		next[t.Name] = t
	}
	if len(next) == 0 {
		// 与 Validate 一致：全部删掉多半是配置写错，而不是「有意停用监听」。
		return 0, 0, 0, ErrNoTargets
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	for name, t := range next {
		old, ok := w.targets[name]
		switch {
		case !ok:
			added++
		case old.equal(t):
			kept++
		default:
			// 同名但参数变了：重启 worker（算一删一增）。
			added++
			removed++
		}
	}
	for name := range w.targets {
		if _, ok := next[name]; !ok {
			removed++
		}
	}

	// 先停被删或参数变化的，再起新增的：避免同名目标同时跑两个 worker。
	//
	// 删除时只在 map 里移除并取消，不等待退出：退出中的 worker 可能还在往
	// out 发最后一条事件，等待它就是让 Reload 阻塞在事件消费速度上。
	// 关闭 out 时由 Run 的 wg.Wait 兜底。
	for name, wk := range w.workers {
		t, ok := next[name]
		if !ok || !w.targets[name].equal(t) {
			wk.cancel()
			delete(w.workers, name)
		}
	}
	w.targets = next
	if w.running {
		for name, t := range next {
			if _, ok := w.workers[name]; !ok {
				w.startLocked(name, t)
			}
		}
	}
	return added, removed, kept, nil
}

// startLocked 起一个目标 worker（调用方持有锁）。
func (w *Watcher) startLocked(name string, t Target) {
	ctx, cancel := context.WithCancel(w.root)
	wk := &targetWorker{cancel: cancel, done: make(chan struct{})}
	w.workers[name] = wk
	out := w.out
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		defer close(wk.done)
		// 返回值只用于记录退出原因：worker 生命周期由 wg 与 done 管理。
		_ = w.runTarget(ctx, t, out)
	}()
}

// runTarget 是单个目标的 worker：订阅 → 转发 → 断了退避重订阅。
//
// 每次断线后、重订阅前，先调用 CatchUp 补齐断线期间的区间：
// 订阅只在「有新日志」时推送，断线窗口里的事件永远丢失，
// 只有区间扫描能把它们捞回来。
func (w *Watcher) runTarget(ctx context.Context, target Target, out chan<- Event) error {
	w.active.Add(1)
	defer w.active.Add(-1)

	q := target.query()
	attempt := 0
	var lastBlock uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		ch, err := w.source.SubscribeTransfers(ctx, q)
		if err == nil {
			attempt = 0
			var caught uint64
			caught, err = w.forward(ctx, target, ch, out, lastBlock)
			if caught > lastBlock {
				lastBlock = caught
			}
			if err == nil {
				// 上游 channel 正常关闭：订阅结束，走重订阅路径。
				err = errors.New("subscription closed")
			}
		}

		if ctx.Err() != nil {
			return nil
		}
		if !errors.Is(err, context.Canceled) {
			w.logWarn("monitor: target interrupted", "target", target.Name, "err", err.Error())
		}

		attempt++
		if w.cfg.MaxRetries > 0 && attempt >= w.cfg.MaxRetries {
			w.logError("monitor: target gave up", "target", target.Name, "attempts", attempt)
			// 目标放弃后返回 nil：其余目标继续工作，进程不因此退出
			// （是否整体不可用由 ActiveTargets 的指标判断）。
			return nil
		}

		// 断线补扫：先补齐 [lastBlock+1, head]，再退避重订阅。
		// 放在退避之前，是因为补扫本身也要占用节点配额。
		if w.cfg.CatchUp != nil && lastBlock > 0 {
			transfers, err := w.cfg.CatchUp(ctx, target, lastBlock+1)
			if err != nil {
				w.logWarn("monitor: catch-up failed", "target", target.Name, "from", lastBlock+1, "err", err.Error())
			}
			for _, t := range transfers {
				select {
				case out <- Event{Target: target.Name, Transfer: t}:
				case <-ctx.Done():
					return nil
				}
				if t.Block > lastBlock {
					lastBlock = t.Block
				}
			}
		}

		if !sleepCtx(ctx, w.backoff(attempt)) {
			return nil
		}
	}
}

// forward 把订阅 channel 里的事件转发到 out，直到 channel 关闭或 ctx 取消。
// 返回已转发事件里的最高区块（调用方据此维护补扫起点）。
func (w *Watcher) forward(ctx context.Context, target Target, ch <-chan chain.Transfer, out chan<- Event, lastBlock uint64) (uint64, error) {
	for {
		select {
		case <-ctx.Done():
			return lastBlock, ctx.Err()
		case t, ok := <-ch:
			if !ok {
				return lastBlock, nil
			}
			select {
			case out <- Event{Target: target.Name, Transfer: t}:
				if t.Block > lastBlock {
					lastBlock = t.Block
				}
			case <-ctx.Done():
				return lastBlock, ctx.Err()
			}
		}
	}
}

// backoff 计算第 n 次重订阅前的等待：base * 2^(n-1)，封顶 MaxBackoff。
func (w *Watcher) backoff(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	const maxShift = 20
	shift := n - 1
	if shift > maxShift {
		shift = maxShift
	}
	d := w.cfg.BaseBackoff << uint(shift)
	if d <= 0 || d > w.cfg.MaxBackoff {
		return w.cfg.MaxBackoff
	}
	return d
}

// sleepCtx 等待 d，ctx 取消时返回 false。
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (w *Watcher) logWarn(msg string, args ...any) {
	if w.log != nil {
		w.log.Warn(msg, args...)
	}
}

func (w *Watcher) logError(msg string, args ...any) {
	if w.log != nil {
		w.log.Error(msg, args...)
	}
}
