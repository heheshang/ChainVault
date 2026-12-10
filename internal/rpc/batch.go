// 本文件给 internal/rpc 加上 JSON-RPC 批量调用能力（T3.3）。
//
// # 为什么不在 eth 包里直接拼报文
//
// 批量请求的麻烦不在"怎么把多个调用装进一个数组"，而在三件事：
//
//  1. **id 匹配**。节点【不保证】按请求顺序返回响应，
//     它只保证每个响应带上自己的 id。必须按 id 匹配回请求，
//     否则第 3 个响应可能被错当成第 1 个地址的余额。
//  2. **错误是逐元素的**。整体 HTTP 成功 ≠ 每个调用都成功。
//     BatchElem.Error 才是每个调用的真相。
//  3. **重试粒度**。批量请求要么整体重发（因为整体失败），
//     要么就整个成功；元素级失败单独重试会把"幂等"问题引进来。
//
// 这三件事都属于"传输层"的职责，因此放在 rpc 包，eth 包只管
// "我要查哪 100 个地址的余额"这种业务语义。
//
// # 响应体上限
//
// 批量不是越大越好：请求体线性膨胀，节点的响应体上限、
// 网关的 body size 限制、我们自己的内存占用全都线性上涨。
// 因此这里对响应体做了硬上限（DefaultMaxResponseBytes），
// 超了直接报错，而不是把超大响应读进内存再 OOM。
package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/kiven/chain/vault/internal/apperr"
)

// ============================================================
// 批量元素
// ============================================================

// BatchElem 是批量请求里的一个调用。
//
// 调用方填 Method / Params，调用后读 Result / Err。
// Err 非 nil 表示【这个调用】失败，而不是整批失败。
type BatchElem struct {
	// Method 是 JSON-RPC 方法名，例如 "eth_getBalance"。
	Method string

	// Params 是调用参数，必须是可 JSON 序列化的值。
	Params []any

	// Result 是该调用的原始结果（JSON 文本）。
	// 只有 Err == nil 时才有意义。
	Result json.RawMessage

	// Err 是该调用自己的错误。
	//
	// 坑：BatchCallContext 返回 nil 只代表【整批的传输层】没问题，
	// 不代表每个元素都成功。不逐个检查 Err 就会把失败当成成功，
	// 拿到一批零值余额还以为地址真的没钱。
	Err error
}

// ============================================================
// 批量请求
// ============================================================

// batchRequest 是批量请求里的单个 JSON-RPC 请求对象。
type batchRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

// batchResponse 是批量响应里的单个 JSON-RPC 响应对象。
type batchResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

// BatchCallContext 发起一次 JSON-RPC 批量调用。
//
// # 语义
//
// 返回的 error 只有两种来源：
//
//   - **整批失败**：HTTP 层失败（连接重置、5xx）、响应体超限、
//     响应格式无法解析、响应条目数与请求数对不上。
//     此时所有元素的 Err 都会被填成同一个错误。
//   - **返回 nil**：整批的传输层没问题。**但每个元素仍可能失败**，
//     失败信息在各自 elems[i].Err 里。
//
// # 重试
//
// 重试粒度是【整批】：只有整批失败（可重试类别）时才把整个批次重发。
// 元素级失败不重试 —— 元素级失败通常是确定性的（地址非法、
// 历史状态被裁剪），重试一万次结果一样。
//
// 只有当批里【所有】方法都在只读白名单内时才允许重试：
// 批次里混进一个写方法时，重发整批可能造成双发。
//
// # 幂等
//
// 整批重发要求批里全部是只读调用 —— 这正是上面的白名单检查所保证的。
func (c *Client) BatchCallContext(ctx context.Context, elems []*BatchElem) error {
	if len(elems) == 0 {
		return nil
	}

	body, indexByID, err := c.encodeBatch(elems)
	if err != nil {
		return err
	}

	readOnly := true
	for _, e := range elems {
		if e == nil {
			continue
		}
		if !IsReadOnlyMethod(e.Method) {
			readOnly = false
			break
		}
	}

	var lastErr error
	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			err = apperr.Wrap(ctx.Err(), "rpc: canceled before batch attempt")
			fillBatchErr(elems, err)
			return err
		}

		// 限流按【批次】计一次：一次批量请求就是一次出站。
		if err := acquire(ctx, c.globalLimiter); err != nil {
			err = apperr.Wrap(err, "rpc: global rate limit wait")
			fillBatchErr(elems, err)
			return err
		}
		if err := acquire(ctx, c.EndpointLimiter(c.cfg.Endpoint)); err != nil {
			err = apperr.Wrap(err, "rpc: endpoint rate limit wait")
			fillBatchErr(elems, err)
			return err
		}

		perr := c.attemptBatch(ctx, body, indexByID, elems)
		if perr == nil {
			return nil
		}
		lastErr = perr

		if !readOnly || !isRetryable(perr, statusOf(perr)) {
			break
		}
		if attempt == c.cfg.MaxRetries {
			break
		}
		delay := c.backoff(attempt)
		c.debug("rpc batch retry", "size", len(elems), "attempt", attempt+1, "delay", delay, "err", perr)
		if werr := sleepCtx(ctx, delay); werr != nil {
			err = apperr.Wrap(werr, "rpc: canceled during batch backoff")
			fillBatchErr(elems, err)
			return err
		}
	}

	translated := translateRPCError(lastErr)
	fillBatchErr(elems, translated)
	return translated
}

// encodeBatch 把元素编码成批量请求体，同时建立 id → 下标的映射。
//
// id 必须由我们生成且唯一：节点靠它把响应还回来。
func (c *Client) encodeBatch(elems []*BatchElem) ([]byte, map[int64]int, error) {
	reqs := make([]batchRequest, 0, len(elems))
	indexByID := make(map[int64]int, len(elems))
	for i, e := range elems {
		if e == nil {
			continue
		}
		if e.Method == "" {
			return nil, nil, fmt.Errorf("rpc: batch element %d has no method", i)
		}
		id := c.idSeq.Add(1)
		indexByID[id] = i
		params := e.Params
		if params == nil {
			params = []any{}
		}
		reqs = append(reqs, batchRequest{
			JSONRPC: "2.0",
			ID:      id,
			Method:  e.Method,
			Params:  params,
		})
	}
	body, err := json.Marshal(reqs)
	if err != nil {
		return nil, nil, apperr.Wrap(err, "rpc: marshal batch request")
	}
	return body, indexByID, nil
}

// attemptBatch 执行一次批量 HTTP 调用。
//
// 返回 nil 表示整批传输层成功（元素级错误已写进 elems[i].Err）。
// 返回错误表示整批失败。
func (c *Client) attemptBatch(ctx context.Context, body []byte, indexByID map[int64]int, elems []*BatchElem) error {
	attemptCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := readLimited(resp.Body, c.cfg.MaxResponseBytes)
	if err != nil {
		return err
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &statusError{
			code: resp.StatusCode,
			body: truncate(string(raw), 512),
		}
	}

	var respBatch []batchResponse
	if err := json.Unmarshal(raw, &respBatch); err != nil {
		return fmt.Errorf("rpc: decode batch response: %w", err)
	}
	if len(respBatch) != len(indexByID) {
		return fmt.Errorf("rpc: batch response size %d does not match request size %d", len(respBatch), len(indexByID))
	}

	// 先把每个元素的 Err 清空：这是重发的关键 —— 上一轮的元素级错误
	// 不能残留到这一轮（否则一次成功的重发仍会报旧错）。
	for _, e := range elems {
		if e != nil {
			e.Err = nil
			e.Result = nil
		}
	}

	for _, r := range respBatch {
		id, err := decodeBatchID(r.ID)
		if err != nil {
			return err
		}
		idx, ok := indexByID[id]
		if !ok {
			return fmt.Errorf("rpc: batch response has unknown id %d", id)
		}
		e := elems[idx]
		if r.Error != nil {
			// 元素级错误：翻译成领域分型（例如 missing trie node
			// → KindStateUnavailable），但不触发整批重试。
			e.Err = translateRPCError(r.Error)
			continue
		}
		if len(r.Result) == 0 {
			e.Err = errors.New("rpc: empty batch result")
			continue
		}
		e.Result = r.Result
	}
	return nil
}

// decodeBatchID 从响应里取回请求 id。
//
// id 在 JSON 里可能是数字也可能是字符串（不同节点实现不一致），
// 两种都要认。
func decodeBatchID(raw json.RawMessage) (int64, error) {
	s := string(raw)
	if s == "" || s == "null" {
		return 0, errors.New("rpc: batch response has no id")
	}
	if s[0] == '"' {
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			return 0, fmt.Errorf("rpc: decode batch id: %w", err)
		}
		var id int64
		if _, err := fmt.Sscanf(str, "%d", &id); err != nil {
			return 0, fmt.Errorf("rpc: batch id %q is not a number", str)
		}
		return id, nil
	}
	var id int64
	if err := json.Unmarshal(raw, &id); err != nil {
		return 0, fmt.Errorf("rpc: decode batch id: %w", err)
	}
	return id, nil
}

// fillBatchErr 把整批错误写进每个元素（整批失败时用）。
func fillBatchErr(elems []*BatchElem, err error) {
	for _, e := range elems {
		if e != nil {
			e.Err = err
			e.Result = nil
		}
	}
}

// statusCoder 由携带 HTTP 状态码的错误实现。
type statusCoder interface {
	StatusCode() int
}

// statusOf 从错误里取 HTTP 状态码（取不到返回 0）。
func statusOf(err error) int {
	var sc statusCoder
	if errors.As(err, &sc) {
		return sc.StatusCode()
	}
	return 0
}

// readLimited 读 body，但最多读 max 字节；超限报错。
//
// 这就是"批量不是越大越好"的那道闸：不让一个超大响应把内存吃光。
func readLimited(r io.Reader, max int64) ([]byte, error) {
	if max <= 0 {
		max = DefaultMaxResponseBytes
	}
	limited := io.LimitReader(r, max+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > max {
		return nil, fmt.Errorf("rpc: batch response exceeds %d bytes", max)
	}
	return raw, nil
}
