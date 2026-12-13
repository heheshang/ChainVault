// Package main 是 ChainVault 索引器进程的运行入口。
//
// # 它只做装配
//
//	环境变量 → config.Indexer
//	         → rpc.Client → eth.Reader（链侧）
//	         → store.Store（库侧）
//	         → indexer.Scanner（扫描逻辑）
//	         → httpserver（查询 API / 指标，作为附属服务）
//
// 扫描逻辑、批次语义、重组回滚全部在 internal/indexer；
// 重试策略在 internal/apperr；HTTP 生命周期在 internal/httpserver。
// 本文件不含业务判断 —— 任何「这里要不要重试」的问题都应该去领域包找答案。
//
// # 为什么错误要分「继续」和「退出」
//
// 索引器是【不能死】的进程：它一停，指标与告警的数据源就断了。
// 但也不是所有错误都该硬扛：
//
//	节点超时 / 限流 / 503      → 退避重试（apperr 判定为可重试）
//	DB 连接抖动                → 退避重试（事务已回滚，游标没动，重试安全）
//	历史状态不可用（归档节点）  → 退出，带上「该换归档节点」的提示
//	链不连续（批次内父哈希断裂）→ 退出，这是重组回滚的活，不能硬扫
//
// 关键性质：重试【不需要任何额外逻辑】就能保证不丢不重 ——
// 因为失败的那一批在数据库里什么都没留下（store.ApplyBatch 单事务），
// 下一次循环自然从同一个游标重来。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
	"github.com/kiven/chain/vault/internal/config"
	"github.com/kiven/chain/vault/internal/httpserver"
	"github.com/kiven/chain/vault/internal/indexer"
	"github.com/kiven/chain/vault/internal/logx"
	"github.com/kiven/chain/vault/internal/metrics"
	"github.com/kiven/chain/vault/internal/rpc"
	"github.com/kiven/chain/vault/internal/store"
)

func main() {
	logger := logx.New()
	ctx := logx.WithTraceID(context.Background(), "indexer")
	logger = logx.WithTrace(ctx, logger)

	if err := run(ctx, logger); err != nil {
		logx.Error(logger, err, "indexer exited")
		os.Exit(1)
	}
	logger.Info("indexer stopped")
}

// run 装配并运行索引器，直到 ctx 被取消或出现不可重试错误。
func run(ctx context.Context, logger *slog.Logger) error {
	cfg, err := config.LoadIndexer()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// SIGINT/SIGTERM 走优雅退出：当前批次写完再退。
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	client, err := rpc.New(rpc.Config{Endpoint: cfg.RPCURL, Logger: logger})
	if err != nil {
		return fmt.Errorf("rpc client: %w", err)
	}
	reader := eth.NewBatchReader(client, eth.NewBatchCaller(client))

	st, err := store.NewWithPool(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("store: %w", err)
	}
	defer st.Close()

	sc := indexer.New(reader, st, indexer.Config{
		Shard:            cfg.Shard,
		StartBlock:       cfg.StartBlock,
		BatchSize:        cfg.BatchSize,
		ChunkSize:        cfg.ChunkSize,
		Concurrency:      cfg.Concurrency,
		ConfirmedLag:     cfg.ConfirmedLag,
		MaxRollbackDepth: cfg.MaxRollbackDepth,
		Filter:           chain.TransferQuery{Tokens: cfg.Tokens},
		Logger:           logger,
	})

	eff := sc.Config()
	logger.Info("indexer starting",
		"rpc", cfg.RPCURL,
		"chain_id", cfg.ChainID,
		"shard", eff.Shard,
		"batch_size", eff.BatchSize,
		"chunk_size", eff.ChunkSize,
		"concurrency", eff.Concurrency,
		"confirmed_lag", eff.ConfirmedLag,
		"max_rollback_depth", eff.MaxRollbackDepth,
		"start_block", eff.StartBlock,
	)

	startAPIServer(ctx, cfg, st, sc, logger)
	startMetricsServer(ctx, cfg, sc, logger)

	return scanLoop(ctx, sc, cfg, logger)
}

// scanLoop 是索引器的主循环。
func scanLoop(ctx context.Context, sc *indexer.Scanner, cfg *config.Indexer, logger *slog.Logger) error {
	for {
		if ctx.Err() != nil {
			return nil
		}

		advanced, next, err := sc.ScanBatch(ctx)
		switch {
		case err == nil && advanced:
			continue
		case err == nil && !advanced:
			// 已追平链头：等一会儿再看。
			if !sleep(ctx, cfg.PollInterval) {
				return nil
			}
			continue
		}

		if ctx.Err() != nil {
			return nil // 停机信号打断了批次；游标没推进，重启后会重扫这一批。
		}
		logx.Error(logger, err, "scan batch failed",
			"next_block", next,
			"retryable", apperr.IsRetryable(err),
		)

		if !apperr.IsRetryable(err) {
			// 不可重试：多半是配置或环境问题（历史状态被裁剪、schema 缺失、
			// 链不连续）。继续重试只会把日志刷满而不解决问题。
			//
			// ErrReorgTooDeep 也走这里，且是有意的：分叉深到超过上限时
			// 自动回滚会把「连错链」变成不可恢复的数据损失，必须人工确认。
			return fmt.Errorf("non-retryable: %w", err)
		}
		if !sleep(ctx, cfg.RetryInterval) {
			return nil
		}
	}
}

// startAPIServer 起查询 API（附属服务：失败只记日志，不拖死索引器）。
func startAPIServer(ctx context.Context, cfg *config.Indexer, st *store.Store, sc *indexer.Scanner, logger *slog.Logger) {
	if cfg.APIAddr == "" {
		return
	}
	h, err := newAPIHandler(st, queryCache(ctx, cfg, logger), sc.Config().Shard, logger)
	if err != nil {
		logger.Error("api disabled", "err", err.Error())
		return
	}
	srv, err := httpserver.New(cfg.APIAddr, h, httpserver.Options{Name: "api", Logger: logger})
	if err != nil {
		logger.Error("api disabled", "err", err.Error())
		return
	}
	srv.Run(ctx)
}

// startMetricsServer 起 /metrics 与 /healthz（默认关闭）。
//
// 只监听回环地址：指标含业务规模信息，不该出公网。
func startMetricsServer(ctx context.Context, cfg *config.Indexer, sc *indexer.Scanner, logger *slog.Logger) {
	if cfg.MetricsAddr == "" {
		return
	}
	m := metrics.New(nil)
	// 指标是持续变化的量：启动时写一次快照，之后周期性刷新，
	// 否则 Prometheus 抓到的永远是启动瞬间的高度。
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			m.SetChainHeight(sc.Config().Shard, sc.Stats().LastScanned)
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	mux := http.NewServeMux()
	m.Register(mux)

	srv, err := httpserver.New(cfg.MetricsAddr, mux, httpserver.Options{Name: "metrics", Logger: logger})
	if err != nil {
		logger.Error("metrics disabled", "err", err.Error())
		return
	}
	srv.Run(ctx)
}

// sleep 等待 d，ctx 取消时返回 false。
//
// 不用 time.Sleep：它不理会 ctx，停机信号要等满整个间隔才生效。
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// 编译期断言：eth.Reader 满足扫描器的 Source（三个方法签名一致）。
var _ indexer.Source = (*eth.Reader)(nil)
