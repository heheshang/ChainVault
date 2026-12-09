// Package apperr 定义 ChainVault 的领域错误分型与可重试语义。
//
// 使用约定（蓝图 T2.1）：
//
//  1. 业务代码只用 errors.Is / errors.As 判错，禁止用字符串匹配判错。
//  2. 包装错误统一用 fmt.Errorf("...: %w", err) 或本包的 Wrap。
//  3. 字符串匹配只允许出现在 Translate 内部——那是整个仓库里唯一一处
//     把 RPC/网络层原始报错翻译成领域语义的地方（协议边界）。
//  4. 可重试语义统一用 IsRetryable(err) 判定，不要在调用点自己拼规则。
package apperr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
)

// ============================================================
// 领域错误分型
// ============================================================

// Kind 是领域错误类别。
type Kind uint8

const (
	// KindUnknown 表示无法归类的错误，默认可重试=false（保守处理，需人工介入）。
	KindUnknown Kind = iota
	// KindNonceConflict 表示 nonce 冲突：nonce too low / too high / 替换类问题。
	KindNonceConflict
	// KindInsufficientFunds 表示余额或 gas 不足以支撑这笔交易。
	KindInsufficientFunds
	// KindNodeUnavailable 表示节点侧问题：超时、503、连接重置、限流等。
	KindNodeUnavailable
	// KindAlreadyKnown 表示交易已在 mempool 中。
	KindAlreadyKnown
	// KindStateUnavailable 表示节点上不存在所查询的历史状态。
	//
	// 典型场景：向非归档节点查询一个较老区块的余额/code，
	// 节点已经把该块的状态裁剪掉了（pruned），只能回答「最新」。
	// 这类错误【不可重试】—— 重试同一个请求还是同样的结果，
	// 唯一解法是换一个提供归档状态的节点。
	KindStateUnavailable
	// KindTransactionNotFound 表示按哈希查不到交易。
	//
	// 可能原因：交易从未发出 / 还在 mempool 未上链（PendingNonceAt 才是对的问法）
	// / 节点没同步到该区块 / 该交易所在区块已被裁剪。
	// 不可重试（短期可重试，但也拿不到；调用方应查 receipt）。
	KindTransactionNotFound
)

// String 返回类别的稳定标识，用于日志与指标标签。
func (k Kind) String() string {
	switch k {
	case KindNonceConflict:
		return "nonce_conflict"
	case KindInsufficientFunds:
		return "insufficient_funds"
	case KindNodeUnavailable:
		return "node_unavailable"
	case KindAlreadyKnown:
		return "already_known"
	case KindStateUnavailable:
		return "state_unavailable"
	case KindTransactionNotFound:
		return "transaction_not_found"
	case KindUnknown:
		return "unknown"
	default:
		return "unknown"
	}
}

// Retryable 返回该类别默认是否可重试。
//
// 可重试的判定标准是「重试不会让状态变得更糟」：
//
//   - KindNodeUnavailable 可重试：失败发生在节点侧，本地状态没有推进，
//     退避后重发是安全的。
//   - KindNonceConflict 不可重试：直接重发还是同一个 nonce，还是会冲突；
//     必须先重新读取链上 nonce 再决策（重试前要换输入，盲目重试等于原地打转）。
//   - KindInsufficientFunds 不可重试：钱不够这件事不会因为重试而改变，
//     重试只会白白消耗 gas 与时间，应该立刻失败并让人去充值。
//   - KindAlreadyKnown 不可重试：交易已经在池子里了，重发是重复劳动；
//     正确动作是去查池子/查收据，而不是再发一笔。
//   - KindUnknown 不可重试：没归类的错误默认不重试，避免放大未知故障。
func (k Kind) Retryable() bool {
	switch k {
	case KindNodeUnavailable:
		return true
	default:
		return false
	}
}

// ============================================================
// 统一错误类型
// ============================================================

// Error 是 apperr 的统一错误类型。
// Kind 决定语义与可重试性，Msg 是给人看的短描述，Cause 保留原始错误。
type Error struct {
	Kind  Kind
	Msg   string
	Cause error
}

// Error 实现 error。
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	base := e.Msg
	if base == "" {
		base = e.Kind.String()
	}
	if e.Cause != nil {
		return base + ": " + e.Cause.Error()
	}
	return base
}

// Unwrap 暴露底层 cause，让 errors.Is / errors.As 能继续向下匹配
// （例如包裹着 context.Canceled 时上游仍能识别出「人主动取消」）。
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is 让同一 Kind 的错误彼此等价。
//
// 这样 errors.Is(Translate(rpcErr), ErrNonceConflict) 成立：
// Translate 出来的是带具体 Msg/Cause 的新实例，不是哨兵指针本身，
// 但两者 Kind 相同即视为匹配。
func (e *Error) Is(target error) bool {
	if e == nil {
		return false
	}
	t, ok := target.(*Error)
	if !ok || t == nil {
		return false
	}
	// KindUnknown 不参与等价判定，避免所有未知错误被误判为同一个。
	if t.Kind == KindUnknown || e.Kind == KindUnknown {
		return false
	}
	return t.Kind == e.Kind
}

// Retryable 实现 RetryableError。
func (e *Error) Retryable() bool {
	if e == nil {
		return false
	}
	return e.Kind.Retryable()
}

// RetryableError 是带可重试语义的错误。
type RetryableError interface {
	error
	// Retryable 报告该错误是否值得重试。
	Retryable() bool
}

// 领域错误哨兵。用 errors.Is 判定，不要直接比较字符串。
var (
	// ErrNonceConflict 表示 nonce 冲突，不可重试：需重新取 nonce 后再决策。
	ErrNonceConflict = &Error{Kind: KindNonceConflict}
	// ErrInsufficientFunds 表示余额不足，不可重试：重试不会让钱变多。
	ErrInsufficientFunds = &Error{Kind: KindInsufficientFunds}
	// ErrNodeUnavailable 表示节点不可用，可重试：退避后重发是安全的。
	ErrNodeUnavailable = &Error{Kind: KindNodeUnavailable}
	// ErrAlreadyKnown 表示交易已在池中，不可重试：应转去查池子/查收据。
	ErrAlreadyKnown = &Error{Kind: KindAlreadyKnown}
	// ErrStateUnavailable 表示节点不提供所查询的历史状态（被裁剪）。
	// 不可重试：需要换用归档节点。
	ErrStateUnavailable = &Error{Kind: KindStateUnavailable}
	// ErrTransactionNotFound 表示按哈希查不到交易。
	ErrTransactionNotFound = &Error{Kind: KindTransactionNotFound}
)

// New 构造一个带分型的错误。cause 可为 nil。
func New(kind Kind, msg string, cause error) *Error {
	return &Error{Kind: kind, Msg: msg, Cause: cause}
}

// Wrap 按项目约定包装错误：fmt.Errorf("...: %w", err)。
// msg 为空时直接返回 err。
func Wrap(err error, msg string) error {
	if err == nil {
		return nil
	}
	if msg == "" {
		return err
	}
	return fmt.Errorf("%s: %w", msg, err)
}

// KindOf 返回错误链上最外层的领域分型。
// 第二个返回值为 false 表示链上没有 apperr 错误。
func KindOf(err error) (Kind, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e.Kind, true
	}
	return KindUnknown, false
}

// IsRetryable 判断错误是否值得重试。
//
// 判定顺序很重要：
//  1. context.Canceled —— 人主动取消，重试无意义（用户可能已经关掉了页面），
//     所以永不重试，即使它被包在别的错误里。
//  2. context.DeadlineExceeded —— 超时是节点/网络侧的客观现象，可重试。
//  3. 链上带 Retryable() 的错误 —— 用它自己的语义。
//  4. net.Error 超时 —— 可重试。
//  5. 其余一律不可重试。
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	// 人主动取消优先于一切。
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var re RetryableError
	if errors.As(err, &re) {
		return re.Retryable()
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return false
}

// ============================================================
// RPC / 网络错误 → 领域错误
// ============================================================

// statusCoder 由携带 HTTP 状态码的错误实现（例如 HTTP 层错误）。
type statusCoder interface {
	StatusCode() int
}

// Translate 把 RPC / 网络层的原始错误翻译成领域错误。
//
// 这是整个仓库里唯一允许出现字符串匹配的地方：它站在协议边界上，
// 把外部不可控的错误文本收敛成有限的几种领域语义。
// 业务代码拿到结果后一律用 errors.Is / errors.As 判定，不要再碰字符串。
//
// 映射规则：
//   - context.Canceled            → 原样保留（人主动取消，不该重试）
//   - context.DeadlineExceeded     → ErrNodeUnavailable（可重试）
//   - 网络层故障（超时/拒绝连接/连接重置）→ ErrNodeUnavailable（可重试）
//   - HTTP 503/502/504/429         → ErrNodeUnavailable（可重试）
//   - "nonce too low" 等           → ErrNonceConflict（不可重试）
//   - "insufficient funds" 等      → ErrInsufficientFunds（不可重试）
//   - "already known" 等           → ErrAlreadyKnown（不可重试）
//   - 其它                         → KindUnknown（不可重试）
func Translate(err error) error {
	if err == nil {
		return nil
	}

	// 人主动取消：保留 context.Canceled 的可判定性（errors.Is 仍为真），
	// 但语义上不可重试。
	if errors.Is(err, context.Canceled) {
		return Wrap(err, "rpc canceled")
	}

	// 超时（含 http.Client 的 os.ErrDeadlineExceeded）：节点侧客观故障，可重试。
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return &Error{Kind: KindNodeUnavailable, Msg: "rpc deadline exceeded", Cause: err}
	}

	// HTTP 状态码优先于文本判断。
	if code, ok := httpStatus(err); ok {
		switch code {
		case 429, 502, 503, 504:
			return &Error{Kind: KindNodeUnavailable, Msg: fmt.Sprintf("rpc http status %d", code), Cause: err}
		}
	}

	// 连接层故障：拒绝连接 / 连接重置 / 管道断开 / 网络超时。
	if isTransportFailure(err) {
		return &Error{Kind: KindNodeUnavailable, Msg: "rpc transport failure", Cause: err}
	}

	if kind, ok := classify(err.Error()); ok {
		return &Error{Kind: kind, Cause: err}
	}

	return &Error{Kind: KindUnknown, Cause: err}
}

// httpStatus 提取错误链上的 HTTP 状态码。
func httpStatus(err error) (int, bool) {
	var sc statusCoder
	if errors.As(err, &sc) {
		return sc.StatusCode(), true
	}
	return 0, false
}

// isTransportFailure 判断是否属于连接层故障（可重试）。
func isTransportFailure(err error) bool {
	if errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return false
}

// classify 把错误文本归类到领域分型。
//
// 注意匹配顺序：先判具体的业务语义（nonce / 资金 / 已在池），
// 再判通用的节点故障，最后才兜底，避免 "insufficient funds" 之类
// 被更宽泛的规则抢走。
func classify(msg string) (Kind, bool) {
	m := strings.ToLower(msg)
	switch {
	case containsAny(m,
		"already known",
		"known transaction",
		"alreadyknown",
	):
		return KindAlreadyKnown, true

	case containsAny(m,
		"nonce too low",
		"nonce too high",
		"nonce has already been used",
		"replacement transaction underpriced",
	):
		return KindNonceConflict, true

	case containsAny(m,
		"insufficient funds",
		"insufficient balance",
		"exceeds balance",
	):
		return KindInsufficientFunds, true

	case containsAny(m,
		"timeout",
		"timed out",
		"deadline exceeded",
		"service unavailable",
		"too many requests",
		"bad gateway",
		"gateway timeout",
		"connection refused",
		"connection reset",
		"unexpected eof",
		"temporarily unavailable",
		"503",
		"429",
		"502",
		"504",
	):
		return KindNodeUnavailable, true

	// 历史状态被裁剪：非归档节点查不到老块的状态。
	// 必须在 "not found" 之前判定，否则会被下面的兜底规则抢走。
	case containsAny(m,
		"missing trie node",
		"state not available",
		"state is not available",
		"required historical state unavailable",
		"historical state unavailable",
		"pruned state",
		"header not found",
		"unknown ancestor",
	):
		return KindStateUnavailable, true

	case containsAny(m,
		"not found",
		"null result",
	):
		return KindTransactionNotFound, true
	}
	return KindUnknown, false
}

// containsAny 判断 s 是否包含任意一个子串。
func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
