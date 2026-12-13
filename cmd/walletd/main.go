// Package main 是 ChainVault 的出金守护进程（walletd）。
//
// # 它在项目里的位置
//
// 出金链路是唯一接触私钥的代码路径：
//
//	HTTP 请求 → 解析校验 → nonce/gas(链上状态) → 风控闸门(签名之前)
//	          → 签名 → 广播 → 审计留痕 → 告警入 outbox
//
// # 为什么出金要单独一个进程
//
// 索引器（cmd/indexer）是只读的：它拿着链和库，永不接触私钥。
// 出金需要主密钥、签名材料与风控的 Redis 令牌桶。把两者放进同一个进程，
// 等于让「读链的代码」和「持密钥的代码」共享地址空间：
// 索引器里任何一个 RPC 解析漏洞都会变成私钥暴露面。进程边界是最便宜的隔离。
//
// # 这个进程刻意不做的事
//
//   - 不建表：schema 归迁移（make migrate）。启动时只检查必需的表在不在。
//   - 不重试 HTTP 请求：风控 + nonce + 签名不是幂等的，重试由调用方带
//     RequestID 决定。进程内只做一次。
//   - 不信任调用方给的 nonce：nonce 由 NonceManager 分配。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/kiven/chain/vault/internal/alert"
	"github.com/kiven/chain/vault/internal/audit"
	"github.com/kiven/chain/vault/internal/chain/eth"
	"github.com/kiven/chain/vault/internal/config"
	"github.com/kiven/chain/vault/internal/httpserver"
	"github.com/kiven/chain/vault/internal/logx"
	"github.com/kiven/chain/vault/internal/metrics"
	"github.com/kiven/chain/vault/internal/risk"
	"github.com/kiven/chain/vault/internal/rpc"
	"github.com/kiven/chain/vault/internal/wallet"
)

func main() {
	logger := logx.New()
	ctx := logx.WithTraceID(context.Background(), "walletd")
	logger = logx.WithTrace(ctx, logger)

	// 子命令 audit-chain：只读地验证审计日志并输出链尾哈希（供外部锚定）。
	// 不启动服务，也不需要 RPC / 数据库。
	if len(os.Args) > 1 && os.Args[1] == "audit-chain" {
		path := os.Getenv("AUDIT_LOG_PATH")
		if path == "" {
			path = "audit/chainvault.audit.log"
		}
		if len(os.Args) > 2 {
			path = os.Args[2]
		}
		if err := printAuditChain(path); err != nil {
			logger.Error("audit chain", "err", err.Error())
			os.Exit(1)
		}
		return
	}

	if err := run(ctx, logger); err != nil {
		logx.Error(logger, err, "walletd exited")
		os.Exit(1)
	}
	logger.Info("walletd stopped")
}

// run 装配并运行出金守护进程，直到 ctx 被取消或出现不可恢复的错误。
func run(ctx context.Context, logger *slog.Logger) error {
	cfg, err := config.LoadWalletd()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	from, err := wallet.DeriveAddress(cfg.Mnemonic, cfg.AddressIndex)
	if err != nil {
		return fmt.Errorf("derive address: %w", err)
	}

	provider, err := wallet.NewEnvKeyProvider(os.Getenv)
	if err != nil {
		return fmt.Errorf("master keys: %w", err)
	}
	sealer, err := wallet.NewSealer(provider)
	if err != nil {
		return fmt.Errorf("sealer: %w", err)
	}

	rpcClient, err := rpc.New(rpc.Config{Endpoint: cfg.RPCURL, Logger: logger})
	if err != nil {
		return fmt.Errorf("rpc client: %w", err)
	}
	reader := eth.NewBatchReader(rpcClient, eth.NewBatchCaller(rpcClient))

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres ping: %w", err)
	}
	if err := checkSchema(ctx, pool); err != nil {
		return err
	}

	redisClient, err := connectRedis(ctx, cfg.RedisURL)
	if err != nil {
		return err
	}
	if redisClient != nil {
		defer func() { _ = redisClient.Close() }()
	}

	gate, riskState, recorder, err := buildRisk(ctx, cfg, pool, redisClient, logger)
	if err != nil {
		return err
	}

	auditLog, err := openAudit(cfg.AuditPath)
	if err != nil {
		return err
	}
	defer auditLog.Close() //nolint:errcheck // 退出路径，错误已无从上报
	go anchorAudit(ctx, auditLog, logger)

	m := metrics.New(nil)
	startDispatcher(ctx, cfg, pool, m, logger)

	broadcaster := &chainBroadcaster{
		reader:    reader,
		from:      from,
		nonce:     wallet.NewNonceManager(from.Hex(), readerNonce{reader: reader}, nonceStore{pool: pool}),
		metrics:   m,
		gasFeeCap: cfg.GasFeeCap,
	}
	withdrawer := &wallet.Withdrawer{
		Mastern:     cfg.Mnemonic,
		Sealer:      sealer,
		Signer:      &hdSigner{mnemonic: cfg.Mnemonic, index: cfg.AddressIndex, keys: provider, addr: from},
		Broadcaster: broadcaster,
		Risk:        riskChecker{gate: gate, state: riskState},
		ChainID:     cfg.ChainID,
	}
	h := &handler{
		withdrawer:  withdrawer,
		broadcaster: broadcaster,
		audit:       auditLog,
		metrics:     m,
		pool:        pool,
		reviewer:    recorder,
		logger:      logger,
		from:        from,
		index:       cfg.AddressIndex,
		gasTipCap:   cfg.GasTipCap,
	}

	startMetrics(ctx, cfg, m, logger)

	logger.Info("walletd starting",
		"addr", cfg.Addr,
		"from", from.Hex(),
		"chain_id", cfg.ChainID,
		"key_id", provider.CurrentKeyID(),
		"risk_rules", gate.RuleNames(),
		"redis", redisClient != nil,
		"audit_path", cfg.AuditPath,
	)
	srv, err := httpserver.New(cfg.Addr, h.routes(), httpserver.Options{Name: "walletd", Logger: logger})
	if err != nil {
		return err
	}
	return srv.Serve(ctx)
}

// connectRedis 连接 Redis；未配置时返回 nil（频控退回进程内实现）。
func connectRedis(ctx context.Context, rawURL string) (*redis.Client, error) {
	if rawURL == "" {
		return nil, nil
	}
	opts, err := risk.ParseRedisURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("redis: %w", err)
	}
	client := redis.NewClient(opts)
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return client, nil
}

// buildRisk 装配风控闸门、它的可读写状态，以及人工复核用的留痕。
func buildRisk(ctx context.Context, cfg *config.Walletd, pool *pgxpool.Pool, rc *redis.Client, logger *slog.Logger) (*risk.Gate, *risk.State, *risk.PostgresRecorder, error) {
	riskCfg, lists, err := risk.EnvConfig(os.Getenv)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("risk config: %w", err)
	}
	recorder := risk.NewPostgresRecorder(pool)
	gate := risk.NewGate(riskCfg, lists, recorder, logger)

	var daily risk.DailyStore
	var limiter risk.RateLimiter
	if rc != nil {
		daily = risk.NewRedisDailyStore(rc)
		if riskCfg.RateBurst > 0 {
			limiter = risk.NewRedisRateLimiter(rc, riskCfg.RateBurst, riskCfg.RatePerSec)
		}
	} else {
		daily = risk.NewMemoryDailyStore()
		if riskCfg.RateBurst > 0 {
			limiter = risk.NewMemoryRateLimiter(riskCfg.RateBurst, riskCfg.RatePerSec)
		}
	}
	return gate, &risk.State{Daily: daily, Limiter: limiter}, recorder, nil
}

// printAuditChain 打印审计日志的链尾哈希后退出。
//
// 运维在定期锚定（上链 / 异地存储）时使用：把这里输出的值记到外部，
// 之后再跑一次 VerifyReader 就能发现越界篡改。
func printAuditChain(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if err := audit.VerifyReader(f); err != nil {
		return fmt.Errorf("audit chain broken: %w", err)
	}
	log, err := audit.Open(path)
	if err != nil {
		return err
	}
	defer log.Close() //nolint:errcheck // 只读用途
	fmt.Println(log.LastHash())
	return nil
}

// anchorAudit 周期性把审计链尾哈希写进日志，供外部锚定（上链 / 异地存储）。
//
// 哈希链只能证明「内部没被改」；能改日志的人可以重算整条链。
// 把链尾哈希定期交给外部系统，越界篡改就与外部记录对不上。
func anchorAudit(ctx context.Context, log *audit.Log, logger *slog.Logger) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			logger.Info("audit chain anchor", "last_hash", log.LastHash())
		}
	}
}

// openAudit 打开哈希链审计日志。
func openAudit(path string) (*audit.Log, error) {
	if dir := dirOf(path); dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("audit dir: %w", err)
		}
	}
	log, err := audit.Open(path)
	if err != nil {
		return nil, fmt.Errorf("audit log: %w", err)
	}
	return log, nil
}

// startDispatcher 启动 outbox 派发器（附属服务：失败只记日志）。
func startDispatcher(ctx context.Context, cfg *config.Walletd, pool *pgxpool.Pool, m *metrics.Metrics, logger *slog.Logger) {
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
	go reportOutbox(ctx, d, m)
}

// reportOutbox 把派发器计数转成指标（低频轮询，避免在热路径上加锁）。
func reportOutbox(ctx context.Context, d *alert.Dispatcher, m *metrics.Metrics) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()

	var lastSent, lastRetried, lastDead int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sent, _, dead, retried := d.Counters()
			lastSent = bump(m, metrics.OutboxSent, lastSent, sent)
			lastRetried = bump(m, metrics.OutboxRetried, lastRetried, retried)
			lastDead = bump(m, metrics.OutboxDead, lastDead, dead)
		}
	}
}

// bump 把 cur-prev 的增量记进指标，返回新的 prev。
//
// 上限 1000：一次轮询里来了几千条消息时，逐个 Inc 会白烧 CPU，
// 而指标的分辨率本来也不需要精确到这个粒度。
func bump(m *metrics.Metrics, result string, prev, cur int64) int64 {
	if delta := cur - prev; delta > 0 {
		for i := int64(0); i < delta && i < 1000; i++ {
			m.RecordOutbox(result)
		}
	}
	return cur
}

// startMetrics 起管理口（默认只绑回环）。
func startMetrics(ctx context.Context, cfg *config.Walletd, m *metrics.Metrics, logger *slog.Logger) {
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

// dirOf 返回路径的目录部分（无目录时返回空串）。
func dirOf(path string) string {
	if i := strings.LastIndex(path, "/"); i > 0 {
		return path[:i]
	}
	return ""
}

// checkSchema 启动时检查必需的表（不建表：schema 归迁移）。
func checkSchema(ctx context.Context, pool *pgxpool.Pool) error {
	var missing []string
	for _, t := range []string{"risk_events", "outbox", "wallet_nonces"} {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+t).Scan(&exists); err != nil {
			return fmt.Errorf("schema check %s: %w", t, err)
		}
		if !exists {
			missing = append(missing, t)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing tables %v: run `make migrate` first", missing)
	}
	return nil
}
