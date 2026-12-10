// Package main 是 ChainVault 的出金守护进程（walletd）。
//
// # 它在项目里的位置
//
// P7 的三块（HD 派生 / 信封加密 / 出金链路）与 T7.3 的风控、T9.3 的审计
// 此前只有库和测试，没有一个真正的进程把它们装起来。本文件就是那个装配点：
//
//	HTTP 请求 → 解析与校验 → nonce/gas(链上状态) → 风控闸门(签名之前)
//	          → 签名 → 广播 → 审计留痕 → 告警入 outbox
//
// # 为什么出金要单独一个进程
//
// 索引器（cmd/indexer）是只读的：它拿着链和库，永不接触私钥。
// 出金需要主密钥、需要签名的私钥材料、需要风控的 Redis 令牌桶。
// 把两者放进同一个进程，等于让「读链的代码」和「持密钥的代码」共享地址空间：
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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/kiven/chain/vault/internal/alert"
	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/audit"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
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

	if err := run(ctx, logger); err != nil {
		logx.Error(logger, err, "walletd exited")
		os.Exit(1)
	}
	logger.Info("walletd stopped")
}

// run 装配并运行出金守护进程，直到 ctx 被取消或出现不可恢复的错误。
func run(ctx context.Context, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// ---- 必需配置（缺失即拒绝启动，不给"猜的默认值"）----
	mnemonic := strings.TrimSpace(os.Getenv("WALLET_MNEMONIC"))
	if mnemonic == "" {
		return errors.New("WALLET_MNEMONIC is not set (never defaults: an empty mnemonic must not silently derive a wallet)")
	}
	rpcURL := strings.TrimSpace(os.Getenv("RPC_URL"))
	if rpcURL == "" {
		return errors.New("RPC_URL is not set")
	}
	chainID, err := envPositiveInt64("CHAIN_ID")
	if err != nil {
		return err
	}
	dbURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dbURL == "" {
		return errors.New("DATABASE_URL is not set")
	}
	index, err := envUint32("WALLET_ADDRESS_INDEX", 0)
	if err != nil {
		return err
	}
	from, err := wallet.DeriveAddress(mnemonic, index)
	if err != nil {
		return fmt.Errorf("derive address: %w", err)
	}

	// ---- 主密钥 + 信封加密 ----
	provider, err := wallet.NewEnvKeyProvider(os.Getenv)
	if err != nil {
		return fmt.Errorf("master keys: %w", err)
	}
	sealer, err := wallet.NewSealer(provider)
	if err != nil {
		return fmt.Errorf("sealer: %w", err)
	}

	// ---- 链与库 ----
	rpcClient, err := rpc.New(rpc.Config{Endpoint: rpcURL, Logger: logger})
	if err != nil {
		return fmt.Errorf("rpc client: %w", err)
	}
	reader := eth.NewBatchReader(rpcClient, eth.NewBatchCaller(rpcClient))

	pool, err := pgxpool.New(ctx, dbURL)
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

	// Redis 可选：配了才有跨进程共享的频控/日累计。
	var redisClient *redis.Client
	if redisURL := strings.TrimSpace(os.Getenv("REDIS_URL")); redisURL != "" {
		opts, err := risk.ParseRedisURL(redisURL)
		if err != nil {
			return fmt.Errorf("redis: %w", err)
		}
		redisClient = redis.NewClient(opts)
		defer func() { _ = redisClient.Close() }()
		if err := redisClient.Ping(ctx).Err(); err != nil {
			return fmt.Errorf("redis ping: %w", err)
		}
	}

	// ---- 风控闸门 ----
	riskCfg, lists, err := risk.EnvConfig(os.Getenv)
	if err != nil {
		return fmt.Errorf("risk config: %w", err)
	}
	gate := risk.NewGate(riskCfg, lists, risk.NewPostgresRecorder(pool), logger)

	var daily risk.DailyStore
	var limiter risk.RateLimiter
	if redisClient != nil {
		daily = risk.NewRedisDailyStore(redisClient)
		if riskCfg.RateBurst > 0 {
			limiter = risk.NewRedisRateLimiter(redisClient, riskCfg.RateBurst, riskCfg.RatePerSec)
		}
	} else {
		daily = risk.NewMemoryDailyStore()
		if riskCfg.RateBurst > 0 {
			limiter = risk.NewMemoryRateLimiter(riskCfg.RateBurst, riskCfg.RatePerSec)
		}
	}
	riskState := &risk.State{Daily: daily, Limiter: limiter, Now: time.Now}

	// ---- 审计日志 ----
	auditPath := envString("AUDIT_LOG_PATH", "audit/chainvault.audit.log")
	if dir := dirOf(auditPath); dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("audit dir: %w", err)
		}
	}
	auditLog, err := audit.Open(auditPath)
	if err != nil {
		return fmt.Errorf("audit log: %w", err)
	}
	defer auditLog.Close() //nolint:errcheck // 退出路径，错误已无从上报

	// ---- 指标 ----
	m := metrics.New(nil)

	// ---- 告警派发器（outbox）----
	logCh := &alert.LogChannel{Logger: logger}
	var webhook alert.Channel
	if u := strings.TrimSpace(os.Getenv("ALERT_WEBHOOK_URL")); u != "" {
		webhook = &alert.WebhookChannel{URL: u}
	}
	dispatcher := alert.NewDispatcher(alert.NewPgOutbox(pool),
		alert.DispatchSender{Routing: alert.DefaultRouting(webhook, nil, logCh), Logger: logger},
		alert.DispatcherConfig{
			Workers:     envIntDefault("OUTBOX_WORKERS", 2),
			BatchSize:   envIntDefault("OUTBOX_BATCH_SIZE", 20),
			MaxAttempts: envIntDefault("OUTBOX_MAX_ATTEMPTS", 5),
			Logger:      logger,
		})
	go func() {
		if err := dispatcher.Run(ctx); err != nil && ctx.Err() == nil {
			logger.Error("outbox dispatcher stopped", "err", err.Error())
		}
	}()

	// ---- 出金链路 ----
	broadcaster := &chainBroadcaster{
		reader:  reader,
		from:    from,
		nonce:   wallet.NewNonceManager(from.Hex(), readerNonce{reader: reader}, nonceStore{pool: pool}),
		metrics: m,
	}
	withdrawer := &wallet.Withdrawer{
		Mastern:     mnemonic,
		Sealer:      sealer,
		Signer:      &hdSigner{mnemonic: mnemonic, index: index},
		Broadcaster: broadcaster,
		Risk:        riskChecker{gate: gate, state: riskState},
		ChainID:     chainID,
	}
	h := &handler{
		withdrawer:  withdrawer,
		broadcaster: broadcaster,
		audit:       auditLog,
		metrics:     m,
		pool:        pool,
		logger:      logger,
		from:        from,
		index:       index,
	}

	// 管理口（指标/健康检查）与业务口分开，管理口默认只绑回环。
	if maddr := envString("METRICS_ADDR", "127.0.0.1:9090"); maddr != "" {
		mux := http.NewServeMux()
		m.Register(mux)
		go func() {
			if err := serve(ctx, maddr, mux, logger, "metrics"); err != nil {
				logger.Error("metrics server stopped", "addr", maddr, "err", err.Error())
			}
		}()
	}
	listenAddr := envString("WALLETD_ADDR", "127.0.0.1:8081")
	logger.Info("walletd starting",
		"addr", listenAddr,
		"from", from.Hex(),
		"chain_id", chainID,
		"key_id", provider.CurrentKeyID(),
		"risk_rules", gate.RuleNames(),
		"redis", redisClient != nil,
		"audit_path", auditPath,
	)
	return serve(ctx, listenAddr, h.routes(), logger, "walletd")
}

// ============================================================
// HTTP
// ============================================================

// withdrawRequestBody 是 POST /withdraw 的请求体。
//
// 刻意不含 nonce：那由链上状态与 NonceManager 决定，调用方给的值只会
// 制造「重复 nonce」。GasLimit 可选（0 = 由节点估计后留余量）。
type withdrawRequestBody struct {
	To        string `json:"to"`
	Amount    string `json:"amount"`
	RequestID string `json:"request_id"`
	GasLimit  uint64 `json:"gas_limit,omitempty"`
}

type withdrawResponseBody struct {
	From      string `json:"from"`
	TxHash    string `json:"tx_hash"`
	Nonce     uint64 `json:"nonce"`
	KeyID     string `json:"key_id"`
	RiskHit   string `json:"risk_hit,omitempty"`
	RequestID string `json:"request_id"`
}

type errorBody struct {
	Error  string `json:"error"`
	Rule   string `json:"rule,omitempty"`
	Reason string `json:"reason,omitempty"`
}

type handler struct {
	withdrawer  *wallet.Withdrawer
	broadcaster *chainBroadcaster
	audit       *audit.Log
	metrics     *metrics.Metrics
	pool        *pgxpool.Pool
	logger      *slog.Logger
	from        common.Address
	index       uint32
}

func (h *handler) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /withdraw", h.withdraw)
	return mux
}

// withdraw 处理一条出金请求。
//
// 审计在三条路径上都写：参数/风控拒绝、广播失败、成功。
// 成功的记录里有 tx 哈希；任何没有记录的请求都可以被追问「它去哪了」。
func (h *handler) withdraw(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	body, req, err := decodeWithdraw(r)
	if err != nil {
		h.auditAppend(audit.Entry{Actor: "walletd", Action: "withdraw.request", Outcome: "error", Detail: err.Error()})
		writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error()})
		return
	}

	nonce, err := h.broadcaster.nonce.Allocate(r.Context())
	if err != nil {
		h.auditAppend(audit.Entry{Actor: "walletd", Action: "withdraw.nonce", Outcome: "error", Subject: req.To.Hex(), Detail: "request=" + req.RequestID + " err=" + err.Error()})
		writeJSON(w, http.StatusServiceUnavailable, errorBody{Error: "nonce allocation failed"})
		return
	}
	gasLimit, err := h.broadcaster.estimateGas(r.Context(), req.Amount, req.To)
	if err != nil {
		h.auditAppend(audit.Entry{Actor: "walletd", Action: "withdraw.gas", Outcome: "error", Subject: req.To.Hex(), Detail: "request=" + req.RequestID + " err=" + err.Error()})
		writeJSON(w, http.StatusServiceUnavailable, errorBody{Error: "gas estimation failed"})
		return
	}
	if body.GasLimit > 0 {
		gasLimit = body.GasLimit
	}

	res, err := h.withdrawer.Execute(r.Context(), wallet.WithdrawRequest{
		Index:     h.index,
		To:        req.To,
		Amount:    req.Amount,
		Nonce:     nonce,
		GasLimit:  gasLimit,
		GasFeeCap: envUint64Default("WALLET_GAS_FEE_CAP", 30_000_000_000),
		GasTipCap: envUint64Default("WALLET_GAS_TIP_CAP", 1_000_000_000),
		RequestID: req.RequestID,
	})
	entry := audit.Entry{
		Actor:   "walletd",
		Action:  "withdraw.sign",
		Subject: req.To.Hex(),
		KeyID:   res.KeyID,
		Detail:  fmt.Sprintf("request=%s amount=%d nonce=%d", req.RequestID, req.Amount, nonce),
	}
	if err != nil {
		entry.Outcome = outcomeOf(err)
		entry.Detail += " err=" + err.Error()
		h.auditAppend(entry)
		h.metrics.RecordBroadcast(entry.Outcome)
		code := http.StatusInternalServerError
		if errors.Is(err, wallet.ErrRiskRejected) {
			code = http.StatusForbidden
		}
		writeJSON(w, code, errorBody{Error: err.Error(), Rule: res.RiskHit})
		return
	}

	entry.Outcome = "allow"
	entry.Detail += " tx=" + res.TxHash.Hex()
	if _, aerr := h.audit.Append(entry); aerr != nil {
		// 广播已经发生；审计失败不能假装成功。返回 500 让调用方去链上核对。
		h.logger.Error("audit append failed after broadcast", "tx", res.TxHash.Hex(), "err", aerr.Error())
		writeJSON(w, http.StatusInternalServerError, errorBody{Error: "broadcast succeeded but audit failed; verify tx on chain"})
		return
	}
	h.metrics.RecordBroadcast(metrics.OutcomeSuccess)
	h.metrics.ObserveAlertLatency(time.Since(start))
	h.enqueueAlert(r.Context(), res, req)

	writeJSON(w, http.StatusOK, withdrawResponseBody{
		From: res.From.Hex(), TxHash: res.TxHash.Hex(), Nonce: nonce,
		KeyID: res.KeyID, RiskHit: res.RiskHit, RequestID: req.RequestID,
	})
}

// auditAppend 写一条审计记录；失败只记日志（审计不是请求成败的前提）。
func (h *handler) auditAppend(e audit.Entry) {
	if _, err := h.audit.Append(e); err != nil {
		h.logger.Error("audit append failed", "err", err.Error())
	}
}

// enqueueAlert 在成功出金后把一条告警写进 outbox（独立事务）。
//
// 失败只记日志：出金已成功，告警是附属通道，不能反过来让调用方以为失败。
func (h *handler) enqueueAlert(ctx context.Context, res wallet.WithdrawResult, req wallet.WithdrawRequest) {
	msg := alert.Message{
		IdempotencyKey: "withdraw:" + res.TxHash.Hex(),
		Severity:       alert.SeverityInfo,
		Title:          "withdrawal broadcast",
		Body:           fmt.Sprintf("from %s to %s amount %d", res.From.Hex(), req.To.Hex(), req.Amount),
		Fields:         map[string]string{"tx": res.TxHash.Hex(), "request_id": req.RequestID},
		At:             time.Now(),
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		h.logger.Error("alert marshal", "err", err.Error())
		return
	}
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		h.logger.Error("alert enqueue begin", "err", err.Error())
		return
	}
	defer tx.Rollback(ctx) //nolint:errcheck // 提交后回滚是 no-op
	if err := alert.Enqueue(ctx, tx, "alert", res.TxHash.Hex(), msg.IdempotencyKey, payload); err != nil {
		h.logger.Error("alert enqueue", "err", err.Error())
		return
	}
	if err := tx.Commit(ctx); err != nil {
		h.logger.Error("alert enqueue commit", "err", err.Error())
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// decodeWithdraw 解析并校验请求体。
func decodeWithdraw(r *http.Request) (withdrawRequestBody, wallet.WithdrawRequest, error) {
	var body withdrawRequestBody
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		return body, wallet.WithdrawRequest{}, fmt.Errorf("invalid json: %w", err)
	}
	if !common.IsHexAddress(body.To) {
		return body, wallet.WithdrawRequest{}, fmt.Errorf("to %q is not a valid address", body.To)
	}
	amount, ok := new(big.Int).SetString(body.Amount, 10)
	if !ok || amount.Sign() <= 0 || !amount.IsUint64() {
		return body, wallet.WithdrawRequest{}, fmt.Errorf("amount %q must be a positive integer", body.Amount)
	}
	if strings.TrimSpace(body.RequestID) == "" {
		return body, wallet.WithdrawRequest{}, errors.New("request_id is required (it is the audit/dedup key)")
	}
	return body, wallet.WithdrawRequest{
		To: common.HexToAddress(body.To), Amount: amount.Uint64(), RequestID: body.RequestID,
	}, nil
}

// outcomeOf 把错误映射成有限的标签集（基数受控）。
func outcomeOf(err error) string {
	switch {
	case errors.Is(err, wallet.ErrRiskRejected):
		return "risk_rejected"
	case errors.Is(err, wallet.ErrAddressMismatch):
		return "address_mismatch"
	default:
		return metrics.OutcomeFailed
	}
}

// ============================================================
// wallet 接口的适配实现
// ============================================================

// hdSigner 是持有助记词的本地签名器（生产应替换为 KMS/HSM）。
type hdSigner struct {
	mnemonic string
	index    uint32
}

// Address 实现 wallet.AddressSigner。
func (s *hdSigner) Address(context.Context) (common.Address, error) {
	return wallet.DeriveAddress(s.mnemonic, s.index)
}

// SignTx 实现 wallet.Signer。
func (s *hdSigner) SignTx(_ context.Context, tx *types.Transaction, chainID int64) (*types.Transaction, error) {
	priv, err := wallet.DerivePrivateKey(s.mnemonic, s.index)
	if err != nil {
		return nil, err
	}
	defer wallet.ZeroKey(priv)
	return types.SignTx(tx, types.LatestSignerForChainID(big.NewInt(chainID)), priv)
}

// chainBroadcaster 负责 gas 估计与原始交易广播；nonce 由 NonceManager 管。
type chainBroadcaster struct {
	reader  *eth.Reader
	from    common.Address
	nonce   *wallet.NonceManager
	metrics *metrics.Metrics
}

// SendTransaction 实现 wallet.Broadcaster：RLP 编码后走 eth_sendRawTransaction。
func (b *chainBroadcaster) SendTransaction(ctx context.Context, tx *types.Transaction) error {
	raw, err := tx.MarshalBinary()
	if err != nil {
		b.metrics.RecordRPC("eth_sendRawTransaction", "encode_error")
		return fmt.Errorf("encode tx: %w", err)
	}
	if _, err := b.reader.SendRawTransaction(ctx, "0x"+hex.EncodeToString(raw)); err != nil {
		b.metrics.RecordRPC("eth_sendRawTransaction", "error")
		return apperr.Wrap(err, "broadcast")
	}
	b.metrics.RecordRPC("eth_sendRawTransaction", "ok")
	return nil
}

// estimateGas 估算一笔转账的 gas，并留 20% 余量。
func (b *chainBroadcaster) estimateGas(ctx context.Context, amount uint64, to common.Address) (uint64, error) {
	call := map[string]any{
		"from":  b.from.Hex(),
		"to":    to.Hex(),
		"value": "0x" + new(big.Int).SetUint64(amount).Text(16),
	}
	raw, err := b.reader.EstimateGas(ctx, call)
	if err != nil {
		return 0, err
	}
	return raw + raw/5, nil
}

// readerNonce 把 eth.Reader 适配成 wallet.NonceAllocator。
type readerNonce struct{ reader *eth.Reader }

func (r readerNonce) PendingNonce(ctx context.Context, addr string) (uint64, error) {
	return r.reader.PendingNonceAt(ctx, chain.Address(addr))
}

// nonceStore 把本地已用 nonce 存到 Postgres（重启后不回退）。
type nonceStore struct{ pool *pgxpool.Pool }

func (s nonceStore) Load(ctx context.Context, addr string) (uint64, bool, error) {
	var n uint64
	err := s.pool.QueryRow(ctx, `SELECT nonce FROM wallet_nonces WHERE address = $1`, addr).Scan(&n)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return n, true, nil
}

func (s nonceStore) Save(ctx context.Context, addr string, nonce uint64) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO wallet_nonces (address, nonce, updated_at)
		VALUES ($1, $2, now())
		ON CONFLICT (address) DO UPDATE SET nonce = EXCLUDED.nonce, updated_at = now()`,
		addr, nonce)
	return err
}

// riskChecker 把 risk.Gate 适配成 wallet.RiskChecker。
type riskChecker struct {
	gate  *risk.Gate
	state *risk.State
}

func (c riskChecker) Check(ctx context.Context, req *wallet.RiskRequest) (wallet.RiskDecision, error) {
	ctx = risk.WithState(ctx, c.state)
	amount, ok := new(big.Int).SetString(req.Amount, 10)
	if !ok {
		return wallet.RiskDecision{}, fmt.Errorf("bad amount %q", req.Amount)
	}
	d, err := c.gate.Check(ctx, &risk.Request{
		Account: req.Account, To: req.To, Amount: amount,
		Asset: req.Asset, RequestID: req.RequestID,
	})
	if err != nil {
		return wallet.RiskDecision{}, err
	}
	return wallet.RiskDecision{Allow: d.Allow, HitRule: d.HitRule, Reason: d.Reason}, nil
}

// ============================================================
// 小工具
// ============================================================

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

func serve(ctx context.Context, addr string, h http.Handler, logger *slog.Logger, name string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	logger.Info(name+" listening", "addr", ln.Addr().String())

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func envString(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envIntDefault(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envUint64Default(key string, def uint64) uint64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envPositiveInt64(key string) (int64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return 0, fmt.Errorf("%s is not set", key)
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s %q must be a positive integer", key, v)
	}
	return n, nil
}

func envUint32(key string, def uint32) (uint32, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%s %q must be a uint32", key, v)
	}
	return uint32(n), nil
}

func dirOf(path string) string {
	if i := strings.LastIndex(path, "/"); i > 0 {
		return path[:i]
	}
	return ""
}
