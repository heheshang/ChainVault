package eth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
)

// ============================================================
// 测试替身
// ============================================================

// batchCallRecord 记录一次批量调用。
type batchCallRecord struct {
	// Size 是这次批量里有几个元素。
	Size int
	// Methods 是每个元素的方法名。
	Methods []string
	// Params 是每个元素的参数。
	Params [][]any
}

// fakeBatchCaller 是一个可脚本化的 BatchCaller。
//
// # 它要验证什么
//
// 验收要求"批次里有 1 个失败时，能定位到具体是哪个地址失败"，
// 所以这个 fake 必须能【按地址】注入失败 —— 而且要保证
// 返回的 elems 顺序与传入的一致（真实的 rpc 层靠 id 匹配，
// 但元素级失败的语义要求调用方能对号入座）。
type fakeBatchCaller struct {
	mu    sync.Mutex
	calls []batchCallRecord

	// failFor 是要失败的地址集合（用 params[0] 匹配）。
	failFor map[string]bool

	// failMsg 是注入的错误文本。
	failMsg string

	// batchErr 是整批级错误（非 nil 时整批失败）。
	batchErr error

	// balance 是返回的余额（十六进制 quantity 字符串）。
	balance string

	// latency 是每次批量调用的模拟延迟。
	latency func() // 预留
}

func newFakeBatchCaller() *fakeBatchCaller {
	return &fakeBatchCaller{
		failFor: map[string]bool{},
		failMsg: "missing trie node",
		balance: "0xde0b6b3a7640000",
	}
}

func (f *fakeBatchCaller) BatchCallContext(ctx context.Context, elems []*BatchElem) error {
	f.mu.Lock()
	rec := batchCallRecord{Size: len(elems)}
	for _, e := range elems {
		rec.Methods = append(rec.Methods, e.Method)
		rec.Params = append(rec.Params, e.Params)
	}
	f.calls = append(f.calls, rec)
	f.mu.Unlock()

	if f.batchErr != nil {
		for _, e := range elems {
			e.Err = f.batchErr
		}
		return f.batchErr
	}

	for _, e := range elems {
		if len(e.Params) == 0 {
			e.Err = errors.New("no params")
			continue
		}
		addr, _ := e.Params[0].(string)
		if f.failFor[addr] {
			e.Err = apperr.Translate(errors.New(f.failMsg))
			continue
		}
		e.Result = json.RawMessage(`"` + f.balance + `"`)
	}
	return nil
}

func (f *fakeBatchCaller) records() []batchCallRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]batchCallRecord, len(f.calls))
	copy(out, f.calls)
	return out
}

func (f *fakeBatchCaller) callCount() int { return len(f.records()) }

// ============================================================
// 测试辅助
// ============================================================

// makeAddrs 生成 n 个不同的合法地址。
func makeAddrs(n int) []chain.Address {
	out := make([]chain.Address, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, chain.NormalizeAddress(fmt.Sprintf("0x%040x", i+1)))
	}
	return out
}

// ============================================================
// 验收 1：批次里有 1 个失败时，能定位到具体是哪个地址
// ============================================================

// TestBalancesAtLocatesFailingAddress 是 T3.3 的核心验收：
// 一批 100 个地址里第 37 个失败时，错误信息必须精确指向那个地址，
// 且其余 99 个的余额仍然可用。
//
// 这条测试存在的理由：BatchCallContext 返回 nil 时，
// 最容易犯的错就是把整批当成成功。逐元素检查是唯一防线。
func TestBalancesAtLocatesFailingAddress(t *testing.T) {
	addrs := makeAddrs(100)
	bad := addrs[37]

	fc := newFakeBatchCaller()
	fc.failFor[bad.String()] = true

	r := NewBatchReader(nil, fc)

	balances, err := r.BalancesAt(context.Background(), addrs, testBlock)
	if err == nil {
		t.Fatal("期望错误：批次里有 1 个元素失败")
	}

	// 断言 1：错误类型是 *BalanceError（元素级失败的汇总）。
	var be *BalanceError
	if !errors.As(err, &be) {
		t.Fatalf("错误类型 = %T, 期望 *BalanceError: %v", err, err)
	}

	// 断言 2：失败列表恰好只有一个，且就是那个地址。
	if len(be.Failures) != 1 {
		t.Fatalf("失败数 = %d, 期望 1: %v", len(be.Failures), be.Failures)
	}
	if be.Failures[0].Address != bad {
		t.Fatalf("失败地址 = %s, 期望 %s", be.Failures[0].Address, bad)
	}

	// 断言 3：错误文本里能直接看到是哪个地址。
	if !strings.Contains(err.Error(), bad.String()) {
		t.Fatalf("错误文本未包含失败地址: %v", err)
	}

	// 断言 4：分型可判定（missing trie node → 状态不可用）。
	if kind, ok := apperr.KindOf(err); !ok || kind != apperr.KindStateUnavailable {
		t.Fatalf("分型 = %v (ok=%v), 期望 KindStateUnavailable", kind, ok)
	}

	// 断言 5：成功那 99 个的余额仍然在结果里（部分成功不是全失败）。
	if len(balances) != 99 {
		t.Fatalf("成功余额数 = %d, 期望 99", len(balances))
	}
	if _, ok := balances[bad]; ok {
		t.Fatalf("失败地址 %s 不应出现在成功结果里", bad)
	}
	for _, a := range addrs {
		if a == bad {
			continue
		}
		if _, ok := balances[a]; !ok {
			t.Fatalf("地址 %s 的余额丢失", a)
		}
	}
}

// TestBalancesAtReportsEveryFailingAddress 验证多个失败时全部列出。
//
// 只报第一个失败是常见 bug：调用方重试一次后还会再遇到下一个，
// 永远收敛不了。
func TestBalancesAtReportsEveryFailingAddress(t *testing.T) {
	addrs := makeAddrs(10)
	fc := newFakeBatchCaller()
	fc.failFor[addrs[2].String()] = true
	fc.failFor[addrs[5].String()] = true
	fc.failFor[addrs[9].String()] = true

	r := NewBatchReader(nil, fc)
	_, err := r.BalancesAt(context.Background(), addrs, testBlock)

	var be *BalanceError
	if !errors.As(err, &be) {
		t.Fatalf("错误类型 = %T, 期望 *BalanceError", err)
	}
	if len(be.Failures) != 3 {
		t.Fatalf("失败数 = %d, 期望 3", len(be.Failures))
	}
	got := be.FailedAddresses()
	want := []chain.Address{addrs[2], addrs[5], addrs[9]}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("失败地址[%d] = %s, 期望 %s", i, got[i], want[i])
		}
	}
}

// ============================================================
// 验收 2：批次大小可配
// ============================================================

// TestBalancesAtSplitsIntoBatches 验证批次大小真的生效。
//
// 100 个地址、批次 30 → 应该是 4 次批量调用（30+30+30+10），
// 而不是 1 次也不是 100 次。
func TestBalancesAtSplitsIntoBatches(t *testing.T) {
	addrs := makeAddrs(100)
	fc := newFakeBatchCaller()
	r := NewBatchReader(nil, fc)
	if err := r.SetBatchSize(30); err != nil {
		t.Fatalf("SetBatchSize 失败: %v", err)
	}

	if _, err := r.BalancesAt(context.Background(), addrs, testBlock); err != nil {
		t.Fatalf("BalancesAt 失败: %v", err)
	}

	recs := fc.records()
	if len(recs) != 4 {
		t.Fatalf("批量次数 = %d, 期望 4", len(recs))
	}
	for i, want := range []int{30, 30, 30, 10} {
		if recs[i].Size != want {
			t.Fatalf("第 %d 批大小 = %d, 期望 %d", i, recs[i].Size, want)
		}
	}
}

// TestBatchSizeDefaultIs100 验证默认批次大小是 100。
func TestBatchSizeDefaultIs100(t *testing.T) {
	r := NewBatchReader(nil, newFakeBatchCaller())
	if got := r.BatchSize(); got != DefaultBatchSize {
		t.Fatalf("默认批次大小 = %d, 期望 %d", got, DefaultBatchSize)
	}
	if DefaultBatchSize != 100 {
		t.Fatalf("DefaultBatchSize = %d, 期望 100", DefaultBatchSize)
	}
}

// TestSetBatchSizeRejectsTooLarge 验证超过上限时报错而不是静默截断。
//
// 静默截断最坏：调用方以为 5000 个地址都查过了，
// 实际只查了前 1000 个，剩下的静默缺失。
func TestSetBatchSizeRejectsTooLarge(t *testing.T) {
	r := NewBatchReader(nil, newFakeBatchCaller())
	if err := r.SetBatchSize(MaxBatchSize + 1); err == nil {
		t.Fatal("期望错误：批次大小超过上限")
	}
	// 上限之内应当接受。
	if err := r.SetBatchSize(MaxBatchSize); err != nil {
		t.Fatalf("SetBatchSize(%d) 失败: %v", MaxBatchSize, err)
	}
}

// TestSetBatchSizeRejectsNegative 验证负数被拒绝。
func TestSetBatchSizeRejectsNegative(t *testing.T) {
	r := NewBatchReader(nil, newFakeBatchCaller())
	if err := r.SetBatchSize(-1); err == nil {
		t.Fatal("期望错误：负批次大小")
	}
}

// TestBalancesAtDedupesAddresses 验证重复地址只查一次。
//
// 重复查是纯浪费：100 个地址里有 30 个重复，实际只有 70 个唯一。
func TestBalancesAtDedupesAddresses(t *testing.T) {
	uniq := makeAddrs(70)
	addrs := make([]chain.Address, 0, 100)
	for i := 0; i < 100; i++ {
		addrs = append(addrs, uniq[i%70])
	}

	fc := newFakeBatchCaller()
	r := NewBatchReader(nil, fc)
	if _, err := r.BalancesAt(context.Background(), addrs, testBlock); err != nil {
		t.Fatalf("BalancesAt 失败: %v", err)
	}
	if got := fc.callCount(); got != 1 {
		t.Fatalf("批量次数 = %d, 期望 1（70 个唯一地址应合并成 1 批）", got)
	}
	recs := fc.records()
	if recs[0].Size != 70 {
		t.Fatalf("批内元素数 = %d, 期望 70", recs[0].Size)
	}
}

// ============================================================
// 验收 3：块高参数
// ============================================================

// TestBalancesAtCarriesExplicitBlock 验证每个批量元素都带显式块高，
// 且绝不含 "latest"。
//
// 批量最容易出的错：拼报文时图省事写 "latest"，
// 于是同一批里的 100 个余额落在 100 个不同区块 —— 快照就裂开了。
func TestBalancesAtCarriesExplicitBlock(t *testing.T) {
	addrs := makeAddrs(10)
	fc := newFakeBatchCaller()
	r := NewBatchReader(nil, fc)

	const block = 0x1234
	if _, err := r.BalancesAt(context.Background(), addrs, block); err != nil {
		t.Fatalf("BalancesAt 失败: %v", err)
	}

	recs := fc.records()
	if len(recs) != 1 {
		t.Fatalf("批量次数 = %d, 期望 1", len(recs))
	}
	wantTag := encodeBlock(block)
	for i, params := range recs[0].Params {
		if len(params) != 2 {
			t.Fatalf("第 %d 个元素参数数 = %d, 期望 2", i, len(params))
		}
		tag, ok := params[1].(string)
		if !ok {
			t.Fatalf("第 %d 个元素块高参数不是字符串: %#v", i, params[1])
		}
		if tag != wantTag {
			t.Fatalf("第 %d 个元素块高 = %q, 期望 %q", i, tag, wantTag)
		}
		if strings.Contains(strings.ToLower(tag), "latest") {
			t.Fatalf("第 %d 个元素用了 latest", i)
		}
	}
}

// ============================================================
// 验收 4：整批失败
// ============================================================

// TestBalancesAtWholeBatchFailure 验证整批失败时所有地址都被标记为失败。
func TestBalancesAtWholeBatchFailure(t *testing.T) {
	addrs := makeAddrs(10)
	fc := newFakeBatchCaller()
	fc.batchErr = errors.New("connection refused")

	r := NewBatchReader(nil, fc)
	balances, err := r.BalancesAt(context.Background(), addrs, testBlock)
	if err == nil {
		t.Fatal("期望错误")
	}
	if len(balances) != 0 {
		t.Fatalf("整批失败时不应有成功余额，实际 %d 个", len(balances))
	}
	var be *BalanceError
	if !errors.As(err, &be) {
		t.Fatalf("错误类型 = %T, 期望 *BalanceError", err)
	}
	if len(be.Failures) != 10 {
		t.Fatalf("失败数 = %d, 期望 10", len(be.Failures))
	}
}

// TestBalancesAtWithoutBatchCallerFails 验证没有批量能力时明确报错，
// 而不是静默退化成逐个调用。
//
// 静默退化最坏：性能回归没人发现，还以为优化生效了。
func TestBalancesAtWithoutBatchCallerFails(t *testing.T) {
	r := NewReader(nil)
	_, err := r.BalancesAt(context.Background(), makeAddrs(3), testBlock)
	if err == nil {
		t.Fatal("期望错误：没有批量能力")
	}
	if !strings.Contains(err.Error(), "batch") {
		t.Fatalf("错误信息未说明是批量能力缺失: %v", err)
	}
}

// TestBalancesAtEmptyInput 验证空输入返回空结果而不是错误。
func TestBalancesAtEmptyInput(t *testing.T) {
	r := NewBatchReader(nil, newFakeBatchCaller())
	balances, err := r.BalancesAt(context.Background(), nil, testBlock)
	if err != nil {
		t.Fatalf("空输入不应报错: %v", err)
	}
	if len(balances) != 0 {
		t.Fatalf("期望空结果，实际 %d 个", len(balances))
	}
}

// ============================================================
// 验收 5：非法地址
// ============================================================

// TestBalancesAtInvalidAddressIsReported 验证非法地址被明确报出来，
// 而不是变成"余额 0"。
//
// 这是"逐元素错误不看就当全成功"的极端版本：
// 非法地址如果不报，调用方会认为该地址余额为 0。
func TestBalancesAtInvalidAddressIsReported(t *testing.T) {
	good := makeAddrs(3)
	bad := chain.NormalizeAddress("0xnothex")

	fc := newFakeBatchCaller()
	r := NewBatchReader(nil, fc)

	addrs := append([]chain.Address{bad}, good...)
	balances, err := r.BalancesAt(context.Background(), addrs, testBlock)
	if err == nil {
		t.Fatal("期望错误：非法地址")
	}
	var be *BalanceError
	if !errors.As(err, &be) {
		t.Fatalf("错误类型 = %T, 期望 *BalanceError", err)
	}
	if len(be.Failures) != 1 || be.Failures[0].Address != bad {
		t.Fatalf("失败明细 = %v, 期望恰好是 %s", be.Failures, bad)
	}
	if _, ok := balances[bad]; ok {
		t.Fatal("非法地址不应出现在成功结果里")
	}
	if len(balances) != 3 {
		t.Fatalf("成功余额数 = %d, 期望 3", len(balances))
	}
}

// TestBalancesAtInvalidAddressNotDoubleCounted 验证非法地址 + 整批失败时，
// 非法地址只被报一次失败。
//
// 双重计数是"整批失败时标记所有地址"与"非法地址单独记失败"
// 两条路径叠加出来的。重复报错会让调用方以为有两个地址坏了。
func TestBalancesAtInvalidAddressNotDoubleCounted(t *testing.T) {
	bad := chain.NormalizeAddress("0xnothex")
	good := makeAddrs(3)

	fc := newFakeBatchCaller()
	fc.batchErr = errors.New("connection refused")

	r := NewBatchReader(nil, fc)
	addrs := append([]chain.Address{bad}, good...)

	_, err := r.BalancesAt(context.Background(), addrs, testBlock)
	if err == nil {
		t.Fatal("期望错误")
	}
	var be *BalanceError
	if !errors.As(err, &be) {
		t.Fatalf("错误类型 = %T, 期望 *BalanceError", err)
	}
	// 4 个地址：1 个非法（本地失败）+ 3 个合法的（整批失败）= 4 条失败，
	// 非法地址只出现一次。
	seen := map[chain.Address]int{}
	for _, f := range be.Failures {
		seen[f.Address]++
	}
	if seen[bad] != 1 {
		t.Fatalf("非法地址失败次数 = %d, 期望 1", seen[bad])
	}
	if len(be.Failures) != 4 {
		t.Fatalf("失败总数 = %d, 期望 4: %v", len(be.Failures), be.Failures)
	}
}

// ============================================================
// 验收 6：快照与批量的一致性
// ============================================================

// TestSnapshotBalancesAtUsesBatch 验证快照的 BalancesAt 在有批量能力时
// 走批量，且块高仍是快照块高。
//
// 这是"同一快照 = 同一时间点"的保证在批量路径上的延续。
func TestSnapshotBalancesAtUsesBatch(t *testing.T) {
	fc := newFakeBatchCaller()
	r := NewBatchReader(nil, fc)
	snap := r.SnapshotAt(testBlock)

	addrs := makeAddrs(50)
	balances, err := snap.BalancesAt(context.Background(), addrs)
	if err != nil {
		t.Fatalf("BalancesAt 失败: %v", err)
	}
	if len(balances) != 50 {
		t.Fatalf("余额数 = %d, 期望 50", len(balances))
	}
	if fc.callCount() != 1 {
		t.Fatalf("批量次数 = %d, 期望 1", fc.callCount())
	}
	recs := fc.records()
	wantTag := encodeBlock(testBlock)
	for _, params := range recs[0].Params {
		if params[1].(string) != wantTag {
			t.Fatalf("块高 = %v, 期望 %q", params[1], wantTag)
		}
	}
}
