// Package main 是 ChainVault 的实时监控守护进程（monitor）。
//
// # 它把四块原本各自孤立的能力连成一条链
//
//	WS 订阅（eth.Subscriber）→ 阈值判定（monitor.Watcher）
//	  → 告警状态机（alert.Machine）→ outbox（Transactional Outbox）
//	  → 多通道投递（webhook / 结构化日志）
//
// 同时并行跑一个对账循环（alert.Reconciler）：订阅负责「现在」，
// 对账负责「刚才那条告警现在确认到哪一步了、是不是被重组撤回了」。
//
// # 为什么订阅与确认要分开
//
// eth_subscribe 只在「有新日志」时推送；「又过了一个块」对它来说无事发生。
// 而告警的可信度恰恰由确认数决定，所以确认推进必须靠轮询链头。
// 两条路互为补充：订阅保证低延迟发现，轮询保证最终状态正确。
//
// # 进程边界
//
// 本进程只读链、只写告警相关的表（alerts / alert_events / outbox）。
// 不碰私钥、不写 transfers —— 那是 walletd 与 indexer 的职责。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kiven/chain/vault/internal/alert"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
	"github.com/kiven/chain/vault/internal/config"
	"github.com/kiven/chain/vault/internal/httpserver"
	"github.com/kiven/chain/vault/internal/logx"
	"github.com/kiven/chain/vault/internal/metrics"
	"github.com/kiven/chain/vault/internal/monitor"
	"github.com/kiven/chain/vault/internal/rpc"
)

func main() {
	logger := logx.New()
	ctx := logx.WithTraceID(context.Background(), "monitor")
	logger = logx.WithTrace(ctx, logger)

	if err := run(ctx, logger); err != nil {
		logx.Error(logger, err, "monitor exited")
		os.Exit(1)
	}
	logger.Info("monitor stopped")
}

func run(ctx context.Context, logger *slog.Logger) error {
	cfg, err := config.LoadMonitor()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	targets, err := buildTargets(cfg.Targets)
	if err != nil {
		return err
	}

	rpcClient, err := rpc.New(rpc.Config{Endpoint: cfg.RPCURL, Logger: logger})
	if err != nil {
		return fmt.Errorf("rpc client: %w", err)
	}
	reader := eth.NewBatchReader(rpcClient, eth.NewBatchCaller(rpcClient))
	subscriber := eth.NewSubscriber(eth.EthClientDialer{URL: cfg.WSURL}, eth.SubscribeConfig{Logger: logger})

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres ping: %w", err)
	}

	m := metrics.New(nil)

	// 状态机与 outbox 共用一个 PgRepo：迁移与消息入队在同一事务里完成，
	// 因此不存在「状态推进了但消息没入队」的窗口。
	repo := alert.NewPgRepo(pool).WithOutbox(alert.OutboxNotifier())
	machine := alert.NewMachine(repo, time.Now, alert.Options{MaxConfirm: cfg.Confirmations})
	defer machine.Close()

	startDispatcher(ctx, cfg, pool, logger)
	startReconciler(ctx, cfg, repo, reader, machine, logger)
	startMetrics(ctx, cfg, m, logger)

	// 启动补扫：把订阅上线之前的空窗期（进程重启、断线）用区间日志补齐。
	// 与实时流重复的转账由告警的 dedup_key 吸收，所以这里不需要额外去重。
	if cfg.BackfillFrom > 0 {
		if err := backfill(ctx, cfg, targets, reader, machine, m, logger); err != nil {
			return err
		}
	}

	watcher := monitor.NewWatcher(monitor.WatcherConfig{
		Targets: targets,
		Logger:  logger,
		CatchUp: catchUp(reader),
	}, subscriber)
	if err := watcher.Validate(); err != nil {
		return err
	}
	events, err := watcher.Run(ctx)
	if err != nil {
		return err
	}
	startActiveTargets(ctx, watcher.ActiveTargets, m)

	// 目标热更新：MONITOR_TARGETS 变化时按 Name 增量起停 worker，
	// 正在工作的订阅不被打断（见 monitor.Watcher.Reload）。
	if cfg.ReloadInterval > 0 {
		startTargetReload(ctx, cfg, watcher, logger)
	}

	logger.Info("monitor starting",
		"rpc", cfg.RPCURL,
		"ws", cfg.WSURL,
		"chain_id", cfg.ChainID,
		"targets", len(targets),
		"confirm_after", cfg.Confirmations,
		"finality", cfg.Finality,
	)

	return consume(ctx, events, machine, m, logger)
}

// startTargetReload 周期性重读 MONITOR_TARGETS，变更时热更新监听目标。
//
// 配置来源可能是 .env 文件（本地）或系统环境变量（生产）：
// 先重载 .env（若有），再重新解析，两者都能感知到变化。
// 解析失败（写到一半的语法错误）只记日志并保留旧配置。
func startTargetReload(ctx context.Context, cfg *config.Monitor, w *monitor.Watcher, logger *slog.Logger) {
	go func() {
		t := time.NewTicker(cfg.ReloadInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}

			if err := config.ReloadDotEnv(); err != nil {
				logger.Warn("reload .env failed", "err", err.Error())
			}
			specs, err := config.MonitorTargets()
			if err != nil {
				logger.Warn("reload targets: invalid MONITOR_TARGETS, keeping old set", "err", err.Error())
				continue
			}
			next, err := buildTargets(specs)
			if err != nil {
				logger.Warn("reload targets: invalid target, keeping old set", "err", err.Error())
				continue
			}
			added, removed, kept, err := w.Reload(next)
			if err != nil {
				logger.Warn("reload targets failed", "err", err.Error())
				continue
			}
			if added > 0 || removed > 0 {
				logger.Info("targets reloaded", "added", added, "removed", removed, "kept", kept)
			}
		}
	}()
}

// catchUp 返回订阅断线后的补扫回调：把 [from, head] 的区间日志捞回来。
//
// 与启动补扫共用 monitor.Backfiller，只是游标由调用方给出。
// 补扫失败只返回错误（调用方记日志并继续重订阅）：断线窗口的缺口
// 比「订阅一直不恢复」次要得多。
func catchUp(reader *eth.Reader) func(ctx context.Context, t monitor.Target, from uint64) ([]chain.Transfer, error) {
	return func(ctx context.Context, t monitor.Target, from uint64) ([]chain.Transfer, error) {
		b := monitor.NewBackfiller(reader, monitor.BackfillConfig{})
		b.SetLastProcessed(from - 1)
		q := chain.TransferQuery{MinAmount: t.MinAmount}
		if !t.Token.IsZero() {
			q.Tokens = []chain.Address{t.Token}
		}
		return b.Backfill(ctx, q)
	}
}

// backfill 在订阅上线之前补齐历史区间，把结果作为普通事件交给状态机。
//
// 每个目标独立一个 Backfiller：游标与去重表都是按目标维护的，
// 一个目标的区间不该推进另一个目标的进度。
func backfill(ctx context.Context, cfg *config.Monitor, targets []monitor.Target, reader *eth.Reader, machine *alert.Machine, m *metrics.Metrics, logger *slog.Logger) error {
	head, err := reader.Head(ctx)
	if err != nil {
		return fmt.Errorf("backfill head: %w", err)
	}
	for _, t := range targets {
		b := monitor.NewBackfiller(reader, monitor.BackfillConfig{})
		if cfg.BackfillFrom > 0 {
			b.SetLastProcessed(cfg.BackfillFrom - 1)
		}
		q := chain.TransferQuery{MinAmount: t.MinAmount}
		if !t.Token.IsZero() {
			q.Tokens = []chain.Address{t.Token}
		}
		transfers, err := b.Backfill(ctx, q)
		if err != nil {
			// 补扫失败不该拖死实时流：订阅仍然能覆盖「现在」，
			// 缺口留给下一次重启或运维手动补。
			logx.Error(logger, err, "backfill failed", "target", t.Name)
			continue
		}
		for _, tr := range transfers {
			handleEvent(ctx, monitor.Event{Target: t.Name, Transfer: tr}, machine, m, logger)
		}
		logger.Info("backfill done", "target", t.Name, "from", cfg.BackfillFrom, "to", head, "transfers", len(transfers))
	}
	return nil
}

// consume 把事件流送进状态机，直到流关闭或 ctx 取消。
//
// 串行消费是刻意的：状态判定依赖前一条的结果（例如「是否已经 CONFIRMED」），
// 并发消费会让同一笔转账被多条 goroutine 同时推进，
// 然后靠乐观锁失败重试去收拾 —— 那是自找的复杂度。
func consume(ctx context.Context, events <-chan monitor.Event, machine *alert.Machine, m *metrics.Metrics, logger *slog.Logger) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			handleEvent(ctx, ev, machine, m, logger)
		}
	}
}

// handleEvent 登记一条告警（DETECTED → CONFIRMING）。
//
// 重复登记是安全的：实时订阅与补扫会重复投递同一笔转账，
// Machine.Detected 用 dedup_key 把它吸收掉。
func handleEvent(ctx context.Context, ev monitor.Event, machine *alert.Machine, m *metrics.Metrics, logger *slog.Logger) {
	t := ev.Transfer
	a := &alert.Alert{
		DedupKey:    string(monitor.MakeDedupKey(t.TxHash, t.LogIndex)),
		Address:     t.To.String(),
		TxHash:      t.TxHash.String(),
		Amount:      amountString(t.Amount),
		BlockNumber: t.Block,
	}
	if _, err := machine.Detected(ctx, a); err != nil {
		logx.Error(logger, err, "alert detect", "target", ev.Target, "tx", a.TxHash)
		return
	}
	m.SetChainHeight(ev.Target, t.Block)
	logger.Info("alert detected",
		"target", ev.Target,
		"to", a.Address,
		"amount", a.Amount,
		"tx", a.TxHash,
		"block", a.BlockNumber,
	)
}

// buildTargets 把配置里的目标翻译成监听目标（含精度换算）。
func buildTargets(specs []config.MonitorTarget) ([]monitor.Target, error) {
	out := make([]monitor.Target, 0, len(specs))
	for _, s := range specs {
		amount, ok := new(big.Int).SetString(s.MinTokens, 10)
		if !ok {
			return nil, fmt.Errorf("target %q: bad min_tokens %q", s.Name, s.MinTokens)
		}
		threshold, err := monitor.ThresholdFromTokens(amount, s.Decimals)
		if err != nil {
			return nil, fmt.Errorf("target %q: %w", s.Name, err)
		}
		out = append(out, monitor.Target{Name: s.Name, Token: s.Token, MinAmount: threshold})
	}
	return out, nil
}

// startDispatcher 启动 outbox 派发器（告警投递的唯一出口）。
func startDispatcher(ctx context.Context, cfg *config.Monitor, pool *pgxpool.Pool, logger *slog.Logger) {
	logCh := &alert.LogChannel{Logger: logger}
	var webhook alert.Channel
	if cfg.WebhookURL != "" {
		webhook = &alert.WebhookChannel{URL: cfg.WebhookURL}
	}
	d := alert.NewDispatcher(alert.NewPgOutbox(pool),
		alert.DispatchSender{Routing: alert.DefaultRouting(webhook, nil, logCh), Logger: logger},
		alert.DispatcherConfig{
			Workers:     cfg.OutboxWorkers,
			BatchSize:   cfg.OutboxBatch,
			MaxAttempts: cfg.OutboxMaxTry,
			Logger:      logger,
		})
	go func() {
		if err := d.Run(ctx); err != nil && ctx.Err() == nil {
			logger.Error("outbox dispatcher stopped", "err", err.Error())
		}
	}()
}

// startReconciler 启动确认数推进与重组撤回。
func startReconciler(ctx context.Context, cfg *config.Monitor, repo alert.ConfirmStore, reader *eth.Reader, machine *alert.Machine, logger *slog.Logger) {
	r := alert.NewReconciler(repo, chainView{reader: reader}, machine, alert.ReconcilerConfig{
		Finality: cfg.Finality,
		Logger:   logger,
	})
	go r.Run(ctx, cfg.PollInterval)
}

// startMetrics 起 /metrics 与 /healthz（附属服务，失败只记日志）。
func startMetrics(ctx context.Context, cfg *config.Monitor, m *metrics.Metrics, logger *slog.Logger) {
	if cfg.MetricsAddr == "" {
		return
	}
	mux := http.NewServeMux()
	m.Register(mux)
	srv, err := httpserver.New(cfg.MetricsAddr, mux, httpserver.Options{Name: "metrics", Logger: logger})
	if err != nil {
		logger.Error("metrics disabled", "err", err.Error())
		return
	}
	srv.Run(ctx)
}

// startActiveTargets 周期性把活跃订阅数写进指标。
//
// 订阅在目标内部自动重连，所以「数」由 Worker 自己维护；
// 这里只负责低频采样，不在热路径上加锁。
func startActiveTargets(ctx context.Context, active func() int, m *metrics.Metrics) {
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			m.SetSubscriptionCount(active())
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
}

// chainView 把 eth.Reader 适配成 alert.ChainView。
type chainView struct{ reader *eth.Reader }

func (c chainView) Head(ctx context.Context) (uint64, error) {
	return c.reader.Head(ctx)
}

func (c chainView) BlockHashAt(ctx context.Context, number uint64) (string, error) {
	b, err := c.reader.BlockByNumber(ctx, number)
	if err != nil {
		return "", err
	}
	return b.Hash.Normalized().String(), nil
}

// amountString 把金额转成十进制字符串（nil 安全）。
func amountString(v *big.Int) string {
	if v == nil {
		return "0"
	}
	return v.String()
}

// 编译期断言。
var (
	_ monitor.BackfillSource = (*eth.Reader)(nil)
	_ alert.ChainView        = chainView{}
	_ chain.Hash             = chain.Hash("")
)
