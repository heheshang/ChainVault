// Package main 是 ChainVault 的索引器进程（蓝图 T6.2 的运行入口）。
//
// # 它做三件事
//
//  1. 装配：环境变量 → rpc 客户端 → eth.Reader（链侧）→ store.Store（库侧）→ indexer.Scanner。
//  2. 长驻循环：反复扫描批次，追平链头后按 PollInterval 轮询等待新块。
//  3. 失败处置：可重试错误退避后继续，不可重试错误直接退出并指出原因。
//
// # 为什么错误要分「继续」和「退出」
//
// 索引器是一个【不能死】的进程：它一停，指标与告警的数据源就断了。
// 但也不是所有错误都该硬扛：
//
//	· 节点超时 / 限流 / 503     → 退避重试（apperr 判定为可重试）
//	· DB 连接抖动              → 退避重试（事务已回滚，游标没动，重试安全）
//	· 历史状态不可用（归档节点）→ 退出，带上"该换归档节点"的提示
//	· 链不连续（批次内父哈希断裂）→ 退出，这是 T6.3 重组回滚的活，不能硬扫
//
// 关键性质：重试【不需要任何额外逻辑】就能保证不丢不重 ——
// 因为失败的那一批在数据库里什么都没留下（store.ApplyBatch 单事务），
// 下一次循环自然从同一个游标重来。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
	"github.com/kiven/chain/vault/internal/config"
	"github.com/kiven/chain/vault/internal/indexer"
	"github.com/kiven/chain/vault/internal/logx"
	"github.com/kiven/chain/vault/internal/rpc"
	"github.com/kiven/chain/vault/internal/store"
)

// envInt 读整数环境变量，缺省时返回 def。
func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// envUint64 读无符号整数环境变量。
func envUint64(key string, def uint64) uint64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

// envDuration 读时长环境变量（如 "5s"）。
func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return def
}

// envTokens 读逗号分隔的代币合约地址列表（空 = 全链 Transfer，不推荐）。
func envTokens(key string) []chain.Address {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]chain.Address, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, chain.NormalizeAddress(p))
		}
	}
	return out
}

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

// run 装配并运行索引器，直到 ctx 被取消（SIGINT/SIGTERM）或出现不可重试错误。
func run(ctx context.Context, logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// 信号：SIGINT/SIGTERM 走优雅退出（当前批次写完再退）。
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// ---- 链侧 ----
	client, err := rpc.New(rpc.Config{
		Endpoint: cfg.RPCURL,
		Logger:   logger,
	})
	if err != nil {
		return fmt.Errorf("rpc client: %w", err)
	}
	reader := eth.NewBatchReader(client, eth.NewBatchCaller(client))

	// ---- 库侧 ----
	st, err := store.NewWithPool(ctx, cfg.DatabaseURL, int32(envInt("INDEXER_DB_MAX_CONNS", 4)))
	if err != nil {
		return fmt.Errorf("store: %w", err)
	}
	defer st.Close()

	// ---- 扫描器 ----
	sc := indexer.New(reader, st, indexer.Config{
		Shard:        envString("INDEXER_SHARD", store.DefaultShard),
		StartBlock:   envUint64("INDEXER_START_BLOCK", 0),
		BatchSize:    envUint64("INDEXER_BATCH_SIZE", indexer.DefaultBatchSize),
		ChunkSize:    envUint64("INDEXER_CHUNK_SIZE", indexer.DefaultChunkSize),
		Concurrency:  envInt("INDEXER_CONCURRENCY", indexer.DefaultConcurrency),
		ConfirmedLag: envUint64("INDEXER_CONFIRMED_LAG", 0),
		Filter: chain.TransferQuery{
			Tokens: envTokens("INDEXER_TOKENS"),
		},
		Logger: logger,
	})

	logger.Info("indexer starting",
		"rpc", cfg.RPCURL,
		"chain_id", cfg.ChainID,
		"shard", sc.Config().Shard,
		"batch_size", sc.Config().BatchSize,
		"chunk_size", sc.Config().ChunkSize,
		"concurrency", sc.Config().Concurrency,
		"start_block", sc.Config().StartBlock,
	)

	poll := envDuration("INDEXER_POLL_INTERVAL", 3*time.Second)
	retry := envDuration("INDEXER_RETRY_INTERVAL", 2*time.Second)

	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		advanced, next, err := sc.ScanBatch(ctx)
		switch {
		case err == nil && advanced:
			continue
		case err == nil && !advanced:
			// 已追平链头：等一会儿再看。
			if !sleep(ctx, poll) {
				return nil
			}
			continue
		}

		// 到这里是 err != nil。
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
			return fmt.Errorf("non-retryable: %w", err)
		}
		if !sleep(ctx, retry) {
			return nil
		}
	}
}

// envString 读字符串环境变量。
func envString(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// sleep 等待 d，ctx 取消时返回 false。
//
// 不用 time.Sleep：它不理会 ctx，停机信号要等满整个间隔才生效（蓝图「并发」坑位）。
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
