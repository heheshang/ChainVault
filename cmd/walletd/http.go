package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kiven/chain/vault/internal/alert"
	"github.com/kiven/chain/vault/internal/audit"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
	"github.com/kiven/chain/vault/internal/metrics"
	"github.com/kiven/chain/vault/internal/risk"
	"github.com/kiven/chain/vault/internal/wallet"
)

// 本文件是出金进程的 HTTP 层：请求解析、链路编排、审计与响应。
//
// 业务语义全部在 internal/wallet.Withdrawer 里；这里只负责
// 「把 HTTP 的失败翻译成状态码」和「无论成败都留下审计」。

// isHexHash 判断 s 是否为 32 字节的 0x hex（交易哈希）。
func isHexHash(s string) bool {
	b, err := hex.DecodeString(strings.TrimPrefix(strings.TrimSpace(s), "0x"))
	return err == nil && len(b) == 32
}

// listPendingReviews 返回等待人工复核的风控事件。
func (h *handler) listPendingReviews(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			writeJSON(w, http.StatusBadRequest, errorBody{Error: "limit must be a positive integer"})
			return
		}
		limit = n
	}
	events, err := h.reviewer.ListPending(r.Context(), limit)
	if err != nil {
		h.logger.Error("list pending reviews", "err", err.Error())
		writeJSON(w, http.StatusInternalServerError, errorBody{Error: "list pending failed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events, "count": len(events)})
}

// reviewRiskEvent 回写一条事件的复核结论。
//
// 状态只接受 approved / rejected；终态事件再次复核会返回 409。
func (h *handler) reviewRiskEvent(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RequestID string `json:"request_id"`
		State     string `json:"state"`
		Note      string `json:"note,omitempty"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "invalid json: " + err.Error()})
		return
	}
	if strings.TrimSpace(body.RequestID) == "" {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "request_id is required"})
		return
	}
	state := risk.ReviewState(body.State)
	if state != risk.ReviewApproved && state != risk.ReviewRejected {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: `state must be "approved" or "rejected"`})
		return
	}
	if err := h.reviewer.ReviewEvent(r.Context(), body.RequestID, state, body.Note); err != nil {
		h.auditAppend(audit.Entry{Actor: "walletd", Action: "risk.review", Outcome: "error", Subject: body.RequestID, Detail: err.Error()})
		writeJSON(w, http.StatusConflict, errorBody{Error: err.Error()})
		return
	}
	h.auditAppend(audit.Entry{Actor: "walletd", Action: "risk.review", Outcome: "allow", Subject: body.RequestID, Detail: string(state)})
	writeJSON(w, http.StatusOK, map[string]string{"request_id": body.RequestID, "state": string(state)})
}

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

// RiskReviewer 是风控事件人工复核的最小能力（*risk.PostgresRecorder 满足）。
//
// 定义在这里而不是直接依赖 risk.PostgresRecorder：nil 时可以整体关闭复核面，
// 测试也能注入替身。
type RiskReviewer interface {
	ListPending(ctx context.Context, limit int) ([]risk.Event, error)
	ReviewEvent(ctx context.Context, requestID string, state risk.ReviewState, note string) error
}

type handler struct {
	withdrawer  *wallet.Withdrawer
	broadcaster *chainBroadcaster
	audit       *audit.Log
	metrics     *metrics.Metrics
	pool        *pgxpool.Pool
	reviewer    RiskReviewer
	logger      *slog.Logger
	from        common.Address
	index       uint32
	gasTipCap   uint64
}

func (h *handler) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /withdraw", h.withdraw)
	mux.HandleFunc("POST /replace", h.replaceTx)
	// 人工复核面：列出待复核的风控事件并回写复核结论。
	// 只在配置了 recorder 时注册（nil 表示本次运行没有持久化留痕）。
	if h.reviewer != nil {
		mux.HandleFunc("GET /risk/pending", h.listPendingReviews)
		mux.HandleFunc("POST /risk/review", h.reviewRiskEvent)
	}
	// 健康检查独立于业务：编排只需要知道「进程还能接请求」，
	// 不该为了探活去构造一笔出金。
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","from":"` + h.from.Hex() + `"}`))
	})
	return mux
}

// replaceRequestBody 是 POST /replace 的请求体。
//
//	action=cancel → to=self、value=0
//	action=speedup → 保留原交易的 to / value / data，只抬高 gas
type replaceRequestBody struct {
	TxHash   string `json:"tx_hash"`
	Action   string `json:"action"`
	ExtraTip string `json:"extra_tip,omitempty"`
}

// replaceTx 对一笔卡在池里的交易做加速或取消。
//
// 两种动作都要求「同 nonce 的新交易」，并带上更高的 gas：
// 节点只接受 gas 涨价至少 10% 的替换交易。
func (h *handler) replaceTx(w http.ResponseWriter, r *http.Request) {
	var body replaceRequestBody
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "invalid json: " + err.Error()})
		return
	}
	if !isHexHash(body.TxHash) {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "tx_hash must be 32-byte hex"})
		return
	}
	hash := common.HexToHash(body.TxHash)
	ctx := r.Context()

	orig, err := h.broadcaster.reader.TransactionByHash(ctx, chain.Hash(hash.Hex()))
	if err != nil {
		h.auditAppend(audit.Entry{Actor: "walletd", Action: "replace.lookup", Outcome: "error", Subject: body.TxHash, Detail: err.Error()})
		writeJSON(w, http.StatusNotFound, errorBody{Error: "tx not found: " + err.Error()})
		return
	}
	if !orig.Pending {
		writeJSON(w, http.StatusConflict, errorBody{Error: "tx already mined; nothing to replace"})
		return
	}
	raw, err := h.broadcaster.reader.TransactionRaw(ctx, chain.Hash(hash.Hex()))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, errorBody{Error: "fetch raw tx: " + err.Error()})
		return
	}
	tx := new(types.Transaction)
	if err := tx.UnmarshalBinary(raw); err != nil {
		writeJSON(w, http.StatusBadGateway, errorBody{Error: "decode raw tx: " + err.Error()})
		return
	}

	priv, err := wallet.DerivePrivateKey(h.withdrawer.Mastern, h.index)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, errorBody{Error: "derive key: " + err.Error()})
		return
	}
	defer wallet.ZeroKey(priv)

	var replaced *types.Transaction
	switch body.Action {
	case "cancel":
		self := h.from
		replaced, err = eth.Cancel(ctx, h.broadcaster, tx, priv, h.withdrawer.ChainID, &self)
	case "speedup":
		var tip *big.Int
		if body.ExtraTip != "" {
			t, ok := new(big.Int).SetString(body.ExtraTip, 10)
			if !ok {
				writeJSON(w, http.StatusBadRequest, errorBody{Error: "extra_tip must be an integer"})
				return
			}
			tip = t
		}
		replaced, err = eth.SpeedUp(ctx, h.broadcaster, tx, priv, h.withdrawer.ChainID, tip)
	default:
		writeJSON(w, http.StatusBadRequest, errorBody{Error: `action must be "cancel" or "speedup"`})
		return
	}
	if err != nil {
		h.auditAppend(audit.Entry{Actor: "walletd", Action: "replace." + body.Action, Outcome: "error", Subject: body.TxHash, Detail: err.Error()})
		writeJSON(w, http.StatusInternalServerError, errorBody{Error: err.Error()})
		return
	}
	h.auditAppend(audit.Entry{Actor: "walletd", Action: "replace." + body.Action, Outcome: "allow", Subject: body.TxHash, Detail: "new=" + replaced.Hash().Hex()})
	writeJSON(w, http.StatusOK, map[string]string{
		"original":    body.TxHash,
		"replacement": replaced.Hash().Hex(),
	})
}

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
		GasFeeCap: h.broadcaster.gasFeeCap,
		GasTipCap: h.gasTipCap,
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
	// 交易已广播、确认数达到阈值后，与链上 nonce 对账一次：
	// 对不上说明本地有漏记或并发出金，必须停下并告警而不是继续发。
	if err := h.broadcaster.nonce.Confirm(r.Context()); err != nil {
		h.logger.Error("nonce confirm after broadcast", "tx", res.TxHash.Hex(), "err", err.Error())
	}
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
