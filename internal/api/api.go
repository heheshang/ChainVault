// Package api 是 ChainVault 的只读查询 API（蓝图 T6.4）。
//
// # 它回答什么问题
//
// 索引器把链上的转账写进 PostgreSQL，但「库里有数据」不等于「数据可用」。
// 本包提供的是面向界面/报表/排障的最小读接口：
//
//	GET /transfers?address=&from=&to=&min_value=&limit=&cursor=
//	GET /meta
//	GET /healthz
//
// # 三条设计约束
//
//  1. **游标分页，不是 offset。** 页码越深 OFFSET 越慢（读出再丢弃），
//     且两次请求之间的新数据会让翻页重复/漏行。游标是「上一页最后一行的
//     排序键」，代价与页深无关、对并发插入稳定。见 internal/store/query.go。
//
//  2. **入口即校验，错误要说人话。** 每个非法参数都返回 400 并指出
//     「哪个参数、期望什么、实际是什么」。地址格式错、limit 超上限、
//     游标损坏都不能变成 500，也不能被静默忽略（静默忽略会让调用方
//     以为过滤生效了）。
//
//  3. **查询参数一律进位置参数。** 本包只把参数解析成类型（uint64 /
//     big.Int / chain.Address），SQL 文本永远不拼接用户字符串
//     （见 store.QueryTransfers）。地址校验是第一道防线，
//     参数化查询是第二道 —— 两道都要有。
//
// # 与索引器的关系
//
// 本包只依赖两个窄接口（TransferQuerier / IndexStatsReader），
// store.Store 恰好满足它们。它不知道索引器怎么扫块，
// 索引器也不知道它怎么分页：一个读、一个写，各自可独立替换与测试。
package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/store"
)

// ============================================================
// 依赖接口（由 store.Store 满足）
// ============================================================

// TransferQuerier 是查询 API 需要的读能力。
//
// 只有一个方法：分页、过滤、排序都是它的一部分。
// 刻意不暴露 CountTransfers 之类的总数查询：总数在大表上是全表扫描，
// 而游标分页本来就不需要总数（这正是它比 offset 分页好的地方之一）。
type TransferQuerier interface {
	QueryTransfers(ctx context.Context, f store.TransferFilter) ([]store.TransferRow, error)
}

// IndexStatsReader 提供索引进度（/meta 用）。
type IndexStatsReader interface {
	LoadIndexStats(ctx context.Context, shard string) (store.IndexStats, error)
}

// ============================================================
// 配置
// ============================================================

// 默认值。
const (
	// DefaultLimit 是未指定 limit 时的页大小。
	DefaultLimit = 50
	// MaxLimit 是页大小上限。
	//
	// 50 的默认值配合 200 的上限：一页 200 行在本地是几毫秒，
	// 但上限存在的意义不是性能，而是「不给客户端一个能一次拉走全表的开关」。
	// 没有上限时 limit=1000000 会占满连接池、拖慢其他请求。
	MaxLimit = 200
)

// Config 是 API 配置。
type Config struct {
	// Transfers 是转账读模型（必填）。
	Transfers TransferQuerier
	// Stats 是索引进度读取器（可选；为 nil 时 /meta 返回 503）。
	Stats IndexStatsReader
	// Shard 是游标分片名，默认 store.DefaultShard。
	Shard string
	// Logger 可选。
	Logger *slog.Logger
	// Now 可选，测试用；默认 time.Now。
	Now func() time.Time
}

// Server 是查询 API 的 http.Handler 装配。
type Server struct {
	q     TransferQuerier
	stats IndexStatsReader
	shard string
	log   *slog.Logger
	now   func() time.Time
}

// New 创建 API 装配。Transfers 为 nil 视为配置错误。
func New(cfg Config) (*Server, error) {
	if cfg.Transfers == nil {
		return nil, errors.New("api: transfers querier is required")
	}
	shard := cfg.Shard
	if shard == "" {
		shard = store.DefaultShard
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Server{q: cfg.Transfers, stats: cfg.Stats, shard: shard, log: cfg.Logger, now: now}, nil
}

// Handler 返回带路由的 http.Handler。
//
// 用标准库 ServeMux 的精确匹配（Go 1.22+ 的 "GET /path" 语法），
// 不引入路由框架：三个端点不值得多一个依赖。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /transfers", s.handleTransfers)
	mux.HandleFunc("GET /meta", s.handleMeta)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	return mux
}

// ============================================================
// 错误响应
// ============================================================

// ErrorBody 是所有非 2xx 响应的统一 JSON 形状。
//
// 固定的字段名（error / param / detail）比自由文本好：
// 客户端可以按 param 高亮出错的输入框，人也能直接读到原因。
type ErrorBody struct {
	// Error 是短分类（如 "invalid limit"）。
	Error string `json:"error"`
	// Param 是出错的查询参数名（可能为空）。
	Param string `json:"param,omitempty"`
	// Detail 是具体原因与期望值。
	Detail string `json:"detail,omitempty"`
}

// writeError 写一个 JSON 错误响应。
func writeError(w http.ResponseWriter, status int, param, format string, args ...any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	body := ErrorBody{
		Error:  http.StatusText(status),
		Param:  param,
		Detail: fmt.Sprintf(format, args...),
	}
	_ = json.NewEncoder(w).Encode(body)
}

// ============================================================
// 参数解析
// ============================================================

// paramError 是「某个查询参数非法」的统一错误。
//
// 它是 400 的唯一来源：处理器里任何 paramError 都意味着用户输入问题，
// 而不是服务端问题。用单独的类型而不是 errors.New 字符串，
// 是为了在 handler 里用 errors.As 区分「400」与「500」，不靠匹配文本。
type paramError struct {
	param  string
	detail string
}

func (e *paramError) Error() string { return fmt.Sprintf("%s: %s", e.param, e.detail) }

func badParam(param, format string, args ...any) error {
	return &paramError{param: param, detail: fmt.Sprintf(format, args...)}
}

// transfersQuery 是解析后的查询条件。
type transfersQuery struct {
	filter store.TransferFilter
}

// parseTransfersQuery 把 URL 查询参数解析成 store.TransferFilter。
//
// 规则：
//   - 空值（`?address=`）视为未提供 —— 浏览器表单和手写 URL 都会出现空值，
//     把它当成「过滤空地址」只会返回空结果，不是用户想要的。
//   - 未知参数不报错（URL 可能带着 _=cache-buster 之类），
//     但已知参数一律严格校验。
//   - limit 缺省为 DefaultLimit；0 或负数或超过 MaxLimit 都是 400。
func parseTransfersQuery(raw map[string][]string) (transfersQuery, error) {
	get := func(k string) string {
		v := raw[k]
		if len(v) == 0 {
			return ""
		}
		return strings.TrimSpace(v[0])
	}
	var q transfersQuery

	if v := get("address"); v != "" {
		addr, err := parseAddress(v)
		if err != nil {
			return q, err
		}
		q.filter.Address = addr
	}
	if v := get("from"); v != "" {
		n, err := parseUint("from", v)
		if err != nil {
			return q, err
		}
		q.filter.FromBlock = &n
	}
	if v := get("to"); v != "" {
		n, err := parseUint("to", v)
		if err != nil {
			return q, err
		}
		q.filter.ToBlock = &n
	}
	if q.filter.FromBlock != nil && q.filter.ToBlock != nil && *q.filter.FromBlock > *q.filter.ToBlock {
		return q, badParam("from", "from (%d) must not be greater than to (%d)",
			*q.filter.FromBlock, *q.filter.ToBlock)
	}
	if v := get("min_value"); v != "" {
		n, err := parseAmount(v)
		if err != nil {
			return q, err
		}
		q.filter.MinValue = n
	}

	q.filter.Limit = DefaultLimit
	if v := get("limit"); v != "" {
		n, err := parseLimit(v)
		if err != nil {
			return q, err
		}
		q.filter.Limit = n
	}

	if v := get("cursor"); v != "" {
		key, err := DecodeCursor(v)
		if err != nil {
			return q, err
		}
		q.filter.Before = &key
	}
	return q, nil
}

// parseAddress 校验并规范化地址。
//
// 只接受 0x + 40 个十六进制字符。不做 EIP-55 校验和校验：
// 查询参数的低级错误（长度不对、含非 hex 字符）必须拦下，
// 而大小写混写是合法写法（用户从区块浏览器复制时常带校验和大小写），
// 一律规范化成小写再查库。
func parseAddress(v string) (chain.Address, error) {
	s := strings.TrimSpace(v)
	if len(s) != 42 || !strings.HasPrefix(s, "0x") && !strings.HasPrefix(s, "0X") {
		return "", badParam("address", "want 0x followed by 40 hex characters, got %q", v)
	}
	for _, c := range s[2:] {
		if !isHexDigit(c) {
			return "", badParam("address", "want 0x followed by 40 hex characters, got %q", v)
		}
	}
	return chain.NormalizeAddress(s), nil
}

func isHexDigit(c rune) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

// parseUint 解析非负十进制整数（区块号）。
func parseUint(param, v string) (uint64, error) {
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0, badParam(param, "want a non-negative integer, got %q", v)
	}
	return n, nil
}

// parseAmount 解析最小单位金额（十进制非负整数，支持到 uint256）。
//
// 用 big.Int 而不是 int64：代币金额是 uint256 量级，
// 1e18 的最小单位金额乘以常见 decimals 早就超过 int64 了。
func parseAmount(v string) (*big.Int, error) {
	n, ok := new(big.Int).SetString(v, 10)
	if !ok || n.Sign() < 0 {
		return nil, badParam("min_value", "want a non-negative integer, got %q", v)
	}
	return n, nil
}

// parseLimit 解析页大小并执行上限。
func parseLimit(v string) (int, error) {
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, badParam("limit", "want an integer in [1, %d], got %q", MaxLimit, v)
	}
	if n < 1 || n > MaxLimit {
		return 0, badParam("limit", "want an integer in [1, %d], got %d", MaxLimit, n)
	}
	return n, nil
}

// ============================================================
// 游标编解码
// ============================================================

// cursorVersion 是游标格式版本。格式将来变了，旧游标会明确报错
// 而不是被解成一段看似合理的错误位置。
const cursorVersion = 1

// EncodeCursor 把一行转账的排序键编码成不透明游标。
//
// 格式是 base64url(JSON)，刻意不暴露给调用方解析：
// 客户端把它当成「上一页的句柄」原样回传即可，
// 这样排序键将来加字段（例如换成 uuid）不用改 API 契约。
// 用 url 编码（不是标准 base64）是因为它会出现在 query string 里，
// 不需要再转义 +/=。
func EncodeCursor(r store.TransferRow) string {
	payload := struct {
		V  int    `json:"v"`
		TS int64  `json:"ts"`
		Tx string `json:"tx"`
		Li int32  `json:"li"`
	}{V: cursorVersion, TS: r.TS.UnixNano(), Tx: r.TxHash, Li: r.LogIndex}
	b, _ := json.Marshal(payload) // 固定结构体，不会失败。
	return base64.RawURLEncoding.EncodeToString(b)
}

// DecodeCursor 解码游标。任何格式问题都返回 400 级的 paramError。
func DecodeCursor(s string) (store.TransferKey, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return store.TransferKey{}, badParam("cursor", "malformed cursor (not base64url): %q", s)
	}
	var payload struct {
		V  int    `json:"v"`
		TS int64  `json:"ts"`
		Tx string `json:"tx"`
		Li int32  `json:"li"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return store.TransferKey{}, badParam("cursor", "malformed cursor (not JSON): %q", s)
	}
	if payload.V != cursorVersion {
		return store.TransferKey{}, badParam("cursor", "unsupported cursor version %d (want %d)", payload.V, cursorVersion)
	}
	if payload.Tx == "" {
		return store.TransferKey{}, badParam("cursor", "cursor is missing tx hash: %q", s)
	}
	return store.TransferKey{
		TS:       time.Unix(0, payload.TS).UTC(),
		TxHash:   payload.Tx,
		LogIndex: payload.Li,
	}, nil
}

// ============================================================
// 响应体
// ============================================================

// TransferItem 是 /transfers 里的一行。
//
// value 用十进制字符串：JSON 数字在 JS 里是 float64，
// 1e18 量级的 uint256 一经过 JSON.parse 就已经不是原来的数了。
type TransferItem struct {
	TxHash      string `json:"tx_hash"`
	LogIndex    int32  `json:"log_index"`
	BlockNumber uint64 `json:"block_number"`
	From        string `json:"from"`
	To          string `json:"to"`
	Token       string `json:"token"`
	Value       string `json:"value"`
	TS          string `json:"ts"`
}

// TransfersResponse 是 /transfers 的响应体。
type TransfersResponse struct {
	Items []TransferItem `json:"items"`
	// NextCursor 非空表示还有下一页；把它原样回传即可。
	NextCursor string `json:"next_cursor,omitempty"`
}

// MetaResponse 是 /meta 的响应体：索引进度与数据可见性。
type MetaResponse struct {
	Shard           string `json:"shard"`
	IndexedBlock    uint64 `json:"indexed_block"`
	ScannedBlock    uint64 `json:"scanned_block"`
	ConfirmedBlock  uint64 `json:"confirmed_block"`
	HasCursor       bool   `json:"has_cursor"`
	CursorUpdatedAt string `json:"cursor_updated_at,omitempty"`
	LatestTransfer  string `json:"latest_transfer_ts,omitempty"`
	// IndexLagBlocks = scanned - confirmed：不是所有数据都已确认。
	IndexLagBlocks uint64 `json:"index_lag_blocks"`
	// AsOf 是这份快照的生成时间。
	AsOf string `json:"as_of"`
}

// ============================================================
// 处理器
// ============================================================

func (s *Server) handleTransfers(w http.ResponseWriter, r *http.Request) {
	q, err := parseTransfersQuery(r.URL.Query())
	if err != nil {
		var pe *paramError
		if errors.As(err, &pe) {
			writeError(w, http.StatusBadRequest, pe.param, "%s", pe.detail)
			return
		}
		writeError(w, http.StatusBadRequest, "", "%s", err)
		return
	}

	// 多取一行用来判断「还有没有下一页」，返回前丢掉。
	// 比额外查一次 count(*) 便宜得多，也不需要总数。
	want := q.filter.Limit
	q.filter.Limit = want + 1
	rows, err := s.q.QueryTransfers(r.Context(), q.filter)
	if err != nil {
		s.logError(r, err)
		writeError(w, http.StatusInternalServerError, "", "query failed")
		return
	}

	resp := TransfersResponse{Items: make([]TransferItem, 0, min(len(rows), want))}
	page := rows
	if len(rows) > want {
		page = rows[:want]
	}
	for _, row := range page {
		resp.Items = append(resp.Items, TransferItem{
			TxHash:      row.TxHash,
			LogIndex:    row.LogIndex,
			BlockNumber: row.BlockNumber,
			From:        row.From.String(),
			To:          row.To.String(),
			Token:       row.Token.String(),
			Value:       row.Value.String(),
			TS:          row.TS.UTC().Format(time.RFC3339Nano),
		})
	}
	if len(rows) > len(page) {
		resp.NextCursor = EncodeCursor(page[len(page)-1])
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleMeta(w http.ResponseWriter, r *http.Request) {
	if s.stats == nil {
		writeError(w, http.StatusServiceUnavailable, "", "index stats are not configured")
		return
	}
	st, err := s.stats.LoadIndexStats(r.Context(), s.shard)
	if err != nil {
		s.logError(r, err)
		writeError(w, http.StatusInternalServerError, "", "load index stats failed")
		return
	}

	resp := MetaResponse{
		Shard:          s.shard,
		IndexedBlock:   st.IndexedBlock,
		ScannedBlock:   st.ScannedBlock,
		ConfirmedBlock: st.ConfirmedBlock,
		HasCursor:      st.HasCursor,
		AsOf:           s.now().UTC().Format(time.RFC3339),
	}
	if st.HasCursor {
		resp.CursorUpdatedAt = st.CursorUpdatedAt.UTC().Format(time.RFC3339)
		if st.ScannedBlock > st.ConfirmedBlock {
			resp.IndexLagBlocks = st.ScannedBlock - st.ConfirmedBlock
		}
	}
	if !st.LatestTransferTS.IsZero() && st.LatestTransferTS.Year() > 1970 {
		resp.LatestTransfer = st.LatestTransferTS.UTC().Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleHealthz 只证明进程活着。
//
// 刻意不在这里 ping 数据库：健康检查被负载均衡器每秒打几十次，
// 每次都开一条数据库往返等于用探活把连接池打满。
// 「数据库能不能查」由 /meta 与 /transfers 的真实错误体现。
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) logError(r *http.Request, err error) {
	if s.log != nil {
		s.log.Error("api: request failed", "path", r.URL.Path, "query", r.URL.RawQuery, "err", err)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
