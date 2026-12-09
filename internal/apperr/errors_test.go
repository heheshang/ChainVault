package apperr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
)

// httpError 是测试用的携带 HTTP 状态码的错误。
type httpError struct {
	code int
	msg  string
}

func (e *httpError) Error() string   { return e.msg }
func (e *httpError) StatusCode() int { return e.code }

// timeoutError 是测试用的 net.Error 超时实现。
type timeoutError struct{}

func (e *timeoutError) Error() string   { return "i/o timeout" }
func (e *timeoutError) Timeout() bool   { return true }
func (e *timeoutError) Temporary() bool { return true }

// ============================================================
// 验收：errors.Is(Translate(rpcErr), ErrNonceConflict) 成立
// ============================================================

// TestTranslateTable 表驱动覆盖蓝图要求的五类映射：
// 超时 / 503 / 余额不足 / nonce too low / already known。
func TestTranslateTable(t *testing.T) {
	tests := []struct {
		name       string
		rpcErr     error
		wantKind   Kind
		wantTarget error
		retryable  bool
	}{
		{
			name:       "超时可重试",
			rpcErr:     context.DeadlineExceeded,
			wantKind:   KindNodeUnavailable,
			wantTarget: ErrNodeUnavailable,
			retryable:  true,
		},
		{
			name:       "503 可重试",
			rpcErr:     &httpError{code: 503, msg: "upstream unavailable"},
			wantKind:   KindNodeUnavailable,
			wantTarget: ErrNodeUnavailable,
			retryable:  true,
		},
		{
			name:       "余额不足不可重试",
			rpcErr:     errors.New("insufficient funds for gas * price + value"),
			wantKind:   KindInsufficientFunds,
			wantTarget: ErrInsufficientFunds,
			retryable:  false,
		},
		{
			name:       "nonce too low 不可重试",
			rpcErr:     errors.New("nonce too low: next nonce 42, tx nonce 41"),
			wantKind:   KindNonceConflict,
			wantTarget: ErrNonceConflict,
			retryable:  false,
		},
		{
			name:       "already known 不可重试",
			rpcErr:     errors.New("already known"),
			wantKind:   KindAlreadyKnown,
			wantTarget: ErrAlreadyKnown,
			retryable:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Translate(tt.rpcErr)

			if got == nil {
				t.Fatal("Translate 返回 nil")
			}
			if kind, ok := KindOf(got); !ok || kind != tt.wantKind {
				t.Fatalf("分型 = %v (ok=%v), 期望 %v", kind, ok, tt.wantKind)
			}
			if !errors.Is(got, tt.wantTarget) {
				t.Fatalf("errors.Is(got, %v) = false, 期望 true", tt.wantTarget)
			}
			if IsRetryable(got) != tt.retryable {
				t.Fatalf("IsRetryable(got) = %v, 期望 %v", IsRetryable(got), tt.retryable)
			}
			var re RetryableError
			if !errors.As(got, &re) {
				t.Fatal("Translate 结果应实现 RetryableError")
			}
			if re.Retryable() != tt.retryable {
				t.Fatalf("Retryable() = %v, 期望 %v", re.Retryable(), tt.retryable)
			}
		})
	}
}

// TestTranslateNonceConflictIs 单独锁住验收条款：
// errors.Is(Translate(rpcErr), ErrNonceConflict) 在模拟 RPC 错误串下成立。
func TestTranslateNonceConflictIs(t *testing.T) {
	rpcErr := errors.New("rpc error: nonce too low")

	if !errors.Is(Translate(rpcErr), ErrNonceConflict) {
		t.Fatal("errors.Is(Translate(rpcErr), ErrNonceConflict) = false, 期望 true")
	}
	// 不同类之间不应互相匹配。
	if errors.Is(Translate(rpcErr), ErrInsufficientFunds) {
		t.Fatal("nonce 错误不应匹配 ErrInsufficientFunds")
	}
	if errors.Is(Translate(rpcErr), ErrNodeUnavailable) {
		t.Fatal("nonce 错误不应匹配 ErrNodeUnavailable")
	}
}

// TestTranslateTextVariants 覆盖节点返回的各种措辞变体，
// 避免真实节点的文案一变就掉进 Unknown。
func TestTranslateTextVariants(t *testing.T) {
	tests := []struct {
		msg  string
		want Kind
	}{
		{"nonce too low", KindNonceConflict},
		{"Nonce too low", KindNonceConflict},
		{"nonce has already been used", KindNonceConflict},
		{"replacement transaction underpriced", KindNonceConflict},
		{"insufficient funds", KindInsufficientFunds},
		{"insufficient balance for transfer", KindInsufficientFunds},
		{"exceeds balance", KindInsufficientFunds},
		{"already known", KindAlreadyKnown},
		{"known transaction: 0xabc", KindAlreadyKnown},
		{"request timed out", KindNodeUnavailable},
		{"connection reset by peer", KindNodeUnavailable},
		{"service unavailable", KindNodeUnavailable},
		{"too many requests", KindNodeUnavailable},
		{"something totally unexpected", KindUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.msg, func(t *testing.T) {
			got := Translate(errors.New(tt.msg))
			kind, ok := KindOf(got)
			if !ok {
				t.Fatalf("KindOf 未识别出分型")
			}
			if kind != tt.want {
				t.Fatalf("分型 = %v, 期望 %v", kind, tt.want)
			}
		})
	}
}

// TestTranslatePrunedState 覆盖"历史状态被裁剪"的措辞变体。
//
// 这类错误必须是 KindStateUnavailable 而不是 KindUnknown：
// Unknown 不可重试，调用方看不出"该换归档节点"；
// 而如果它被误判成可重试，节点会一直被无脑重试。
func TestTranslatePrunedState(t *testing.T) {
	msgs := []string{
		"missing trie node",
		"state not available",
		"required historical state unavailable",
		"historical state unavailable",
		"header not found",
		"unknown ancestor",
	}
	for _, msg := range msgs {
		t.Run(msg, func(t *testing.T) {
			got := Translate(errors.New(msg))
			kind, ok := KindOf(got)
			if !ok || kind != KindStateUnavailable {
				t.Fatalf("分型 = %v (ok=%v), 期望 KindStateUnavailable", kind, ok)
			}
			if IsRetryable(got) {
				t.Fatal("历史状态缺失不可重试：重试没有用，要换归档节点")
			}
			if !errors.Is(got, ErrStateUnavailable) {
				t.Fatal("应匹配 ErrStateUnavailable")
			}
		})
	}
}

// TestTranslateNotFoundIsTransactionNotFound "not found" 归类为交易未找到。
func TestTranslateNotFoundIsTransactionNotFound(t *testing.T) {
	got := Translate(errors.New("transaction not found"))
	kind, ok := KindOf(got)
	if !ok || kind != KindTransactionNotFound {
		t.Fatalf("分型 = %v (ok=%v), 期望 KindTransactionNotFound", kind, ok)
	}
	if IsRetryable(got) {
		t.Fatal("查不到交易不应可重试")
	}
}

// TestStateUnavailableNotConfusedWithNodeUnavailable 保证"状态缺失"
// 不会被节点故障规则抢走。
//
// 顺序敏感：节点故障的关键词更常见，如果先匹配它，
// "missing trie node" 会被误判成可重试的节点故障。
func TestStateUnavailableNotConfusedWithNodeUnavailable(t *testing.T) {
	got := Translate(errors.New("missing trie node"))
	if errors.Is(got, ErrNodeUnavailable) {
		t.Fatal("历史状态缺失不应被归类为节点不可用")
	}
}

// ============================================================
// context.Canceled 与 DeadlineExceeded 的区分
// ============================================================

// TestContextCanceledNotRetryable 坑位验收：
// context.Canceled 是人主动取消，不该重试；
// context.DeadlineExceeded 是客观超时，可重试。
func TestContextCanceledNotRetryable(t *testing.T) {
	canceled := Translate(context.Canceled)
	if IsRetryable(canceled) {
		t.Fatal("context.Canceled 不应可重试")
	}
	if !errors.Is(canceled, context.Canceled) {
		t.Fatal("Translate(context.Canceled) 应保留 errors.Is(context.Canceled) 可判定")
	}

	deadline := Translate(context.DeadlineExceeded)
	if !IsRetryable(deadline) {
		t.Fatal("context.DeadlineExceeded 应可重试")
	}
	if !errors.Is(deadline, context.DeadlineExceeded) {
		t.Fatal("Translate(context.DeadlineExceeded) 应保留 errors.Is 可判定")
	}
}

// TestCanceledWrappedStillNotRetryable 人主动取消即使用 fmt.Errorf 包起来也不该重试。
func TestCanceledWrappedStillNotRetryable(t *testing.T) {
	wrapped := fmt.Errorf("broadcast tx: %w", context.Canceled)
	if IsRetryable(wrapped) {
		t.Fatal("被包装的 context.Canceled 不应可重试")
	}
}

// TestTransportFailureRetryable 网络层故障（连接拒绝/超时）应归为可重试。
func TestTransportFailureRetryable(t *testing.T) {
	if !IsRetryable(Translate(&timeoutError{})) {
		t.Fatal("网络超时应可重试")
	}
	if !IsRetryable(Translate(fmt.Errorf("dial tcp: %w", errors.New("connection refused")))) {
		t.Fatal("连接拒绝应可重试")
	}
	if !IsRetryable(Translate(fmt.Errorf("read: %w", os.ErrDeadlineExceeded))) {
		t.Fatal("os.ErrDeadlineExceeded 应可重试")
	}
}

// TestHTTPStatusRetryable 429/502/503/504 归为节点不可用。
func TestHTTPStatusRetryable(t *testing.T) {
	for _, code := range []int{429, 502, 503, 504} {
		err := Translate(&httpError{code: code, msg: "upstream"})
		if !errors.Is(err, ErrNodeUnavailable) {
			t.Fatalf("HTTP %d 应归为 ErrNodeUnavailable", code)
		}
		if !IsRetryable(err) {
			t.Fatalf("HTTP %d 应可重试", code)
		}
	}
}

// ============================================================
// 包装约定与 errors.As
// ============================================================

// TestWrapKeepsChain 验证 fmt.Errorf("%w") 约定下错误链不被切断。
func TestWrapKeepsChain(t *testing.T) {
	inner := Translate(errors.New("already known"))
	wrapped := fmt.Errorf("eth_sendRawTransaction: %w", inner)

	if !errors.Is(wrapped, ErrAlreadyKnown) {
		t.Fatal("包装后应仍能 errors.Is 命中 ErrAlreadyKnown")
	}
	if kind, ok := KindOf(wrapped); !ok || kind != KindAlreadyKnown {
		t.Fatalf("包装后分型 = %v (ok=%v), 期望 already_known", kind, ok)
	}
}

// TestWrapHelper 验证 apperr.Wrap 与约定一致。
func TestWrapHelper(t *testing.T) {
	if Wrap(nil, "x") != nil {
		t.Fatal("Wrap(nil, ...) 应返回 nil")
	}
	wrapped := Wrap(ErrNonceConflict, "dispatch")
	if !errors.Is(wrapped, ErrNonceConflict) {
		t.Fatal("Wrap 应保留错误链")
	}
}

// TestErrorsAs 验证可以用 errors.As 取出 *apperr.Error 拿到具体信息。
func TestErrorsAs(t *testing.T) {
	err := Translate(errors.New("nonce too low: next nonce 9, tx nonce 8"))

	var e *Error
	if !errors.As(err, &e) {
		t.Fatal("errors.As 应能取出 *apperr.Error")
	}
	if e.Kind != KindNonceConflict {
		t.Fatalf("Kind = %v, 期望 nonce_conflict", e.Kind)
	}
	if e.Cause == nil {
		t.Fatal("Cause 应保留原始错误")
	}
	if e.Error() == "" {
		t.Fatal("Error() 不应为空")
	}
}

// TestUnwrapExposesCause 验证 Unwrap 能向下暴露底层 cause。
func TestUnwrapExposesCause(t *testing.T) {
	cause := errors.New("boom")
	err := New(KindNodeUnavailable, "rpc", cause)

	if !errors.Is(err, cause) {
		t.Fatal("Unwrap 应暴露 cause")
	}
	if !errors.Is(err, ErrNodeUnavailable) {
		t.Fatal("同 Kind 应彼此等价")
	}
}

// TestKindString 锁定指标标签的稳定取值。
func TestKindString(t *testing.T) {
	cases := map[Kind]string{
		KindNonceConflict:       "nonce_conflict",
		KindInsufficientFunds:   "insufficient_funds",
		KindNodeUnavailable:     "node_unavailable",
		KindAlreadyKnown:        "already_known",
		KindStateUnavailable:    "state_unavailable",
		KindTransactionNotFound: "transaction_not_found",
		KindUnknown:             "unknown",
	}
	for k, want := range cases {
		if k.String() != want {
			t.Fatalf("Kind(%d).String() = %q, 期望 %q", k, k.String(), want)
		}
	}
}

// TestUnknownNotRetryable 未知错误默认不可重试，避免放大未知故障。
func TestUnknownNotRetryable(t *testing.T) {
	err := Translate(errors.New("boom"))
	if IsRetryable(err) {
		t.Fatal("未知错误不应可重试")
	}
	if IsRetryable(nil) {
		t.Fatal("nil 不应可重试")
	}
}

// TestRetryableKindTable 单独覆盖 Kind.Retryable() 的语义表。
func TestRetryableKindTable(t *testing.T) {
	tests := []struct {
		kind Kind
		want bool
	}{
		{KindNodeUnavailable, true},
		{KindNonceConflict, false},
		{KindInsufficientFunds, false},
		{KindAlreadyKnown, false},
		{KindStateUnavailable, false},
		{KindTransactionNotFound, false},
		{KindUnknown, false},
	}
	for _, tt := range tests {
		if got := tt.kind.Retryable(); got != tt.want {
			t.Fatalf("Kind(%v).Retryable() = %v, 期望 %v", tt.kind, got, tt.want)
		}
	}
}

// TestRetryAfterHint 确认 net.Error 的 Timeout 语义被识别（避免 net.Error 被忽略）。
func TestRetryAfterHint(t *testing.T) {
	var ne net.Error = &timeoutError{}
	if !ne.Timeout() {
		t.Fatal("测试桩本身应有 Timeout")
	}
	if !IsRetryable(&timeoutError{}) {
		t.Fatal("net.Error 超时应可重试")
	}
	_ = time.Second
}

// ============================================================
// nil 与边界
// ============================================================

// TestNilError 验证 nil receiver 与 nil error 都不 panic 且语义正确。
func TestNilError(t *testing.T) {
	var e *Error
	if e.Error() != "<nil>" {
		t.Fatalf("nil Error() = %q, 期望 <nil>", e.Error())
	}
	if e.Unwrap() != nil {
		t.Fatal("nil Unwrap() 应为 nil")
	}
	if e.Retryable() {
		t.Fatal("nil 不应可重试")
	}
	if e.Is(ErrNonceConflict) {
		t.Fatal("nil 不应匹配任何目标")
	}
	if Translate(nil) != nil {
		t.Fatal("Translate(nil) 应返回 nil")
	}
	if IsRetryable(nil) {
		t.Fatal("IsRetryable(nil) 应为 false")
	}
	if kind, ok := KindOf(nil); ok || kind != KindUnknown {
		t.Fatal("KindOf(nil) 应返回 unknown, false")
	}
}

// TestErrorWithoutMsg 覆盖 Msg 为空时的 Error() 输出路径。
func TestErrorWithoutMsg(t *testing.T) {
	err := New(KindNodeUnavailable, "", nil)
	if err.Error() != "node_unavailable" {
		t.Fatalf("Error() = %q, 期望 node_unavailable", err.Error())
	}
	err2 := New(KindNodeUnavailable, "rpc down", nil)
	if err2.Error() != "rpc down" {
		t.Fatalf("Error() = %q, 期望 rpc down", err2.Error())
	}
}

// TestWrapWithEmptyMsg 覆盖 Wrap 的空 msg 分支。
func TestWrapWithEmptyMsg(t *testing.T) {
	if Wrap(ErrAlreadyKnown, "") != ErrAlreadyKnown {
		t.Fatal("Wrap 空 msg 应原样返回")
	}
}

// TestKindOfNonApperr 覆盖链上没有 apperr 错误的情况。
func TestKindOfNonApperr(t *testing.T) {
	if _, ok := KindOf(errors.New("plain")); ok {
		t.Fatal("普通错误不应有领域分型")
	}
}

// TestUnknownKindNotEqual 覆盖 Is 中 KindUnknown 不参与等价判定。
func TestUnknownKindNotEqual(t *testing.T) {
	unknown := &Error{Kind: KindUnknown}
	if unknown.Is(ErrNonceConflict) {
		t.Fatal("unknown 不应与具体 kind 等价")
	}
	if ErrNonceConflict.Is(unknown) {
		t.Fatal("具体 kind 不应与 unknown 等价")
	}
}

// TestIsWithNonApperrTarget 覆盖 Is 的类型断言失败分支。
func TestIsWithNonApperrTarget(t *testing.T) {
	if ErrNonceConflict.Is(errors.New("x")) {
		t.Fatal("与非 apperr 目标不应等价")
	}
}

// TestKindStringUnknownDefault 覆盖 Kind.String 的 default 分支。
func TestKindStringUnknownDefault(t *testing.T) {
	if Kind(200).String() != "unknown" {
		t.Fatalf("未知 Kind 应返回 unknown, 得到 %q", Kind(200).String())
	}
}

// TestIsRetryableFallbacks 覆盖 IsRetryable 的兜底分支：无 net.Error 时不可重试。
func TestIsRetryableFallbacks(t *testing.T) {
	if IsRetryable(errors.New("plain error")) {
		t.Fatal("普通错误不应可重试")
	}
}
