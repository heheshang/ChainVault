package config

import (
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
)

// 本文件是三个可部署进程的环境变量映射。
//
// 分层约定：
//
//	config 只负责「环境变量 → 结构体」，并给出【进程级】默认值
//	  （监听地址、轮询间隔、日志路径这类 cmd 自己的选择）；
//	领域包（indexer / monitor / alert / risk）负责自己的【算法默认值】
//	  （批次大小、退避基数、确认数）—— 传 0 给它们即可。
//
// 这样默认值只有一个出处：谁定义语义，谁定义默认值。
// cmd 层因此退化成纯粹的装配代码，读配置不再散落在 300 行的 main 里。

// Indexer 是索引器进程的配置。
type Indexer struct {
	RPCURL      string
	ChainID     string
	DatabaseURL string

	// Shard 是游标分片名（空 = 领域包默认）。
	Shard string
	// StartBlock 是空库时的起始块高。
	StartBlock uint64
	// BatchSize / ChunkSize / Concurrency / ConfirmedLag / MaxRollbackDepth
	// 为 0 时由 indexer.Config 填默认值。
	BatchSize        uint64
	ChunkSize        uint64
	Concurrency      int
	ConfirmedLag     uint64
	MaxRollbackDepth uint64

	// Tokens 是代币合约白名单（空 = 全链 Transfer）。
	Tokens []chain.Address
	// DBMaxConns 是连接池大小。
	DBMaxConns int32

	// APIAddr 是查询 API 监听地址（空 = 不启动）。
	APIAddr string
	// MetricsAddr 是 /metrics 与 /healthz 的监听地址（空 = 不启动）。
	MetricsAddr string
	// QueryCacheTTL 为 0 表示关闭查询缓存。
	QueryCacheTTL time.Duration
	// RedisURL 是查询缓存的 L2（空 = 只用进程内 L1）。
	RedisURL string

	// PollInterval 是追平链头后的轮询间隔。
	PollInterval time.Duration
	// RetryInterval 是可重试错误的退避间隔。
	RetryInterval time.Duration
}

// LoadIndexer 读取索引器配置。
func LoadIndexer() (*Indexer, error) {
	loadDotEnv()
	rpcURL, err := RequireEnv("RPC_URL", "")
	if err != nil {
		return nil, err
	}
	chainID, err := RequireEnv("CHAIN_ID", "")
	if err != nil {
		return nil, err
	}
	dbURL, err := RequireEnv("DATABASE_URL", "")
	if err != nil {
		return nil, err
	}

	c := &Indexer{
		RPCURL:           rpcURL,
		ChainID:          chainID,
		DatabaseURL:      dbURL,
		Shard:            EnvString("INDEXER_SHARD", ""),
		StartBlock:       EnvUint64("INDEXER_START_BLOCK", 0),
		BatchSize:        EnvUint64("INDEXER_BATCH_SIZE", 0),
		ChunkSize:        EnvUint64("INDEXER_CHUNK_SIZE", 0),
		Concurrency:      EnvInt("INDEXER_CONCURRENCY", 0),
		ConfirmedLag:     EnvUint64("INDEXER_CONFIRMED_LAG", 0),
		MaxRollbackDepth: EnvUint64("INDEXER_MAX_ROLLBACK_DEPTH", 0),
		DBMaxConns:       EnvInt32("INDEXER_DB_MAX_CONNS", 4),
		APIAddr:          EnvString("API_ADDR", "127.0.0.1:8080"),
		MetricsAddr:      EnvString("METRICS_ADDR", ""),
		QueryCacheTTL:    EnvDuration("QUERY_CACHE_TTL", 0),
		RedisURL:         EnvString("REDIS_URL", ""),
		PollInterval:     EnvDuration("INDEXER_POLL_INTERVAL", 3*time.Second),
		RetryInterval:    EnvDuration("INDEXER_RETRY_INTERVAL", 2*time.Second),
	}
	for _, raw := range EnvList("INDEXER_TOKENS") {
		c.Tokens = append(c.Tokens, chain.NormalizeAddress(raw))
	}
	return c, nil
}

// Monitor 是实时监控进程的配置。
type Monitor struct {
	RPCURL  string
	ChainID string
	// WSURL 是订阅用的 WebSocket 端点（eth_subscribe 只能走 WS）。
	WSURL       string
	DatabaseURL string
	RedisURL    string

	// Targets 是监听目标（代币合约 + 阈值）。
	Targets []MonitorTarget

	// BackfillFrom 是补扫起点（0 = 从链头开始，不补历史）。
	BackfillFrom uint64

	// Confirmations 是「多少确认算 CONFIRMED」（可以发告警）。
	Confirmations uint64
	// Finality 是「多少确认算 FINALIZED」（可以归档）。
	Finality uint64

	WebhookURL    string
	OutboxWorkers int
	OutboxBatch   int
	OutboxMaxTry  int

	MetricsAddr  string
	PollInterval time.Duration
	// ReloadInterval 是热更新 MONITOR_TARGETS 的检查周期（0 = 关闭）。
	ReloadInterval time.Duration
}

// MonitorTarget 是一个监听目标。
type MonitorTarget struct {
	Name  string
	Token chain.Address
	// MinTokens 是「人类可读」的最小金额（如 "100000"）。
	MinTokens string
	// Decimals 是该代币精度（用于把 MinTokens 换算成最小单位）。
	Decimals uint8
}

// LoadMonitor 读取监控进程配置。
func LoadMonitor() (*Monitor, error) {
	loadDotEnv()
	rpcURL, err := RequireEnv("RPC_URL", "")
	if err != nil {
		return nil, err
	}
	wsURL, err := RequireEnv("WS_URL", "eth_subscribe requires a ws:// or wss:// endpoint")
	if err != nil {
		return nil, err
	}
	chainID, err := RequireEnv("CHAIN_ID", "")
	if err != nil {
		return nil, err
	}
	dbURL, err := RequireEnv("DATABASE_URL", "")
	if err != nil {
		return nil, err
	}

	c := &Monitor{
		RPCURL:         rpcURL,
		WSURL:          wsURL,
		ChainID:        chainID,
		DatabaseURL:    dbURL,
		RedisURL:       EnvString("REDIS_URL", ""),
		BackfillFrom:   EnvUint64("MONITOR_BACKFILL_FROM", 0),
		Confirmations:  EnvUint64("MONITOR_CONFIRMATIONS", 0),
		Finality:       EnvUint64("MONITOR_FINALITY", 0),
		WebhookURL:     EnvString("ALERT_WEBHOOK_URL", ""),
		OutboxWorkers:  EnvInt("OUTBOX_WORKERS", 2),
		OutboxBatch:    EnvInt("OUTBOX_BATCH_SIZE", 20),
		OutboxMaxTry:   EnvInt("OUTBOX_MAX_ATTEMPTS", 5),
		MetricsAddr:    EnvString("MONITOR_METRICS_ADDR", "127.0.0.1:9091"),
		PollInterval:   EnvDuration("MONITOR_POLL_INTERVAL", 15*time.Second),
		ReloadInterval: EnvDuration("MONITOR_RELOAD_INTERVAL", 0),
	}

	// 监听目标用逗号分隔的四元组，避免引入配置文件格式：
	//   MONITOR_TARGETS="name:token:min_tokens:decimals, ..."
	targets, err := MonitorTargets()
	if err != nil {
		return nil, err
	}
	c.Targets = targets
	return c, nil
}

// MonitorTargets 解析当前的 MONITOR_TARGETS（热更新路径复用它）。
func MonitorTargets() ([]MonitorTarget, error) {
	var out []MonitorTarget
	for _, spec := range EnvList("MONITOR_TARGETS") {
		t, err := ParseMonitorTarget(spec)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if len(out) == 0 {
		return nil, &MissingEnvError{
			Key:  "MONITOR_TARGETS",
			Hint: "format name:token:min_tokens:decimals, e.g. usdt:0x...:100000:6",
		}
	}
	return out, nil
}

// ParseMonitorTarget 解析 "name:token:min:decimals"。
func ParseMonitorTarget(spec string) (MonitorTarget, error) {
	parts := strings.Split(strings.TrimSpace(spec), ":")
	if len(parts) != 4 {
		return MonitorTarget{}, &InvalidEnvError{
			Key: "MONITOR_TARGETS", Value: spec, Want: "name:token:min_tokens:decimals",
		}
	}
	n, err := strconv.ParseUint(strings.TrimSpace(parts[3]), 10, 8)
	if err != nil {
		return MonitorTarget{}, &InvalidEnvError{
			Key: "MONITOR_TARGETS", Value: spec, Want: "decimals 0-255",
		}
	}
	if _, ok := new(big.Int).SetString(strings.TrimSpace(parts[2]), 10); !ok {
		return MonitorTarget{}, &InvalidEnvError{
			Key: "MONITOR_TARGETS", Value: spec, Want: "min_tokens as a non-negative integer",
		}
	}
	return MonitorTarget{
		Name:      strings.TrimSpace(parts[0]),
		Token:     chain.NormalizeAddress(parts[1]),
		MinTokens: strings.TrimSpace(parts[2]),
		Decimals:  Uint8(n),
	}, nil
}

// Walletd 是出金守护进程的配置（密钥材料不在结构体里另行传递）。
type Walletd struct {
	RPCURL      string
	ChainID     int64
	DatabaseURL string
	RedisURL    string

	// Mnemonic 是助记词（生产应从 KMS 注入）。
	Mnemonic string
	// AddressIndex 是派生地址下标。
	AddressIndex uint32

	Addr        string
	MetricsAddr string

	AuditPath string

	WebhookURL    string
	OutboxWorkers int
	OutboxBatch   int
	OutboxMaxTry  int

	GasFeeCap uint64
	GasTipCap uint64
}

// LoadWalletd 读取出金进程配置。
func LoadWalletd() (*Walletd, error) {
	loadDotEnv()
	mnemonic, err := RequireEnv("WALLET_MNEMONIC",
		"never defaults: an empty mnemonic must not silently derive a wallet")
	if err != nil {
		return nil, err
	}
	rpcURL, err := RequireEnv("RPC_URL", "")
	if err != nil {
		return nil, err
	}
	chainID, err := RequirePositiveInt64("CHAIN_ID")
	if err != nil {
		return nil, err
	}
	dbURL, err := RequireEnv("DATABASE_URL", "")
	if err != nil {
		return nil, err
	}

	return &Walletd{
		RPCURL:        rpcURL,
		ChainID:       chainID,
		DatabaseURL:   dbURL,
		RedisURL:      EnvString("REDIS_URL", ""),
		Mnemonic:      mnemonic,
		AddressIndex:  uint32(EnvInt("WALLET_ADDRESS_INDEX", 0)),
		Addr:          EnvString("WALLETD_ADDR", "127.0.0.1:8081"),
		MetricsAddr:   EnvString("METRICS_ADDR", "127.0.0.1:9090"),
		AuditPath:     EnvString("AUDIT_LOG_PATH", "audit/chainvault.audit.log"),
		WebhookURL:    EnvString("ALERT_WEBHOOK_URL", ""),
		OutboxWorkers: EnvInt("OUTBOX_WORKERS", 2),
		OutboxBatch:   EnvInt("OUTBOX_BATCH_SIZE", 20),
		OutboxMaxTry:  EnvInt("OUTBOX_MAX_ATTEMPTS", 5),
		GasFeeCap:     EnvUint64("WALLET_GAS_FEE_CAP", 30_000_000_000),
		GasTipCap:     EnvUint64("WALLET_GAS_TIP_CAP", 1_000_000_000),
	}, nil
}
