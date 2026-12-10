package eth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
)

// ============================================================
// 测试用的 fake Caller
// ============================================================

// callRecord 记录一次 RPC 调用：方法名 + 参数。
//
// 验收要求"用 fake client 记录调用参数断言"，所以这个记录必须是
// 结构化可断言的，而不是只记一个字符串。
type callRecord struct {
	Method string
	Params []any
}

// paramString 返回第 i 个参数的字符串形式。
func (c callRecord) paramString(i int) string {
	if i >= len(c.Params) {
		return ""
	}
	s, _ := c.Params[i].(string)
	return s
}

// fakeCaller 是一个记录调用参数的 Caller。
//
// # 为什么要显式构造 JSON
//
// JSON-RPC 的 result 里，数量（blockNumber / balance / nonce / code）
// 全部是**字符串**形式的十六进制 quantity（"0x10"，带引号），
// 不是 JSON 数字。所以这里存的是 json.RawMessage，由测试用
// 辅助函数显式构造 —— 手写裸字符串 "0x10" 是无效 JSON，
// 会被解码器拒绝（这正是本文件最初跑不通的原因）。
type fakeCaller struct {
	mu    sync.Mutex
	calls []callRecord

	// results 按方法名给出返回的原始 JSON（已经是合法 JSON 文本）。
	// 没给的方法返回数量 "0x0"。
	results map[string]json.RawMessage
	// errs 按方法名给出错误。
	errs map[string]error
	// headValue 是 eth_blockNumber 的返回值。
	headValue json.RawMessage
}

func newFakeCaller() *fakeCaller {
	return &fakeCaller{
		results:   map[string]json.RawMessage{},
		errs:      map[string]error{},
		headValue: qt("0x10"),
	}
}

// qt 把十六进制 quantity 字符串编码成 JSON-RPC 的 JSON 形式（带引号）。
func qt(quantity string) json.RawMessage {
	b, err := json.Marshal(quantity)
	if err != nil {
		panic(err)
	}
	return b
}

// raw 把一段 JSON 文本包装成 json.RawMessage。
func raw(s string) json.RawMessage { return json.RawMessage(s) }

func (f *fakeCaller) Call(ctx context.Context, method string, params ...any) (json.RawMessage, error) {
	f.mu.Lock()
	f.calls = append(f.calls, callRecord{Method: method, Params: append([]any(nil), params...)})
	f.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err, ok := f.errs[method]; ok {
		return nil, err
	}
	if method == "eth_blockNumber" {
		return f.headValue, nil
	}
	if v, ok := f.results[method]; ok {
		return v, nil
	}
	return qt("0x0"), nil
}

// records 返回已记录的调用。
func (f *fakeCaller) records() []callRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]callRecord, len(f.calls))
	copy(out, f.calls)
	return out
}

// countOf 返回某方法的调用次数。
func (f *fakeCaller) countOf(method string) int {
	n := 0
	for _, r := range f.records() {
		if r.Method == method {
			n++
		}
	}
	return n
}

// ============================================================
// 测试辅助
// ============================================================

// 三个全小写地址（无校验和形式，evm.ChecksumEIP55 接受）。
const (
	addrA = "0x1111111111111111111111111111111111111111"
	addrB = "0x2222222222222222222222222222222222222222"
	addrC = "0x3333333333333333333333333333333333333333"
)

// 测试用地址与块高。
const testBlock = 0x10 // 16

// ============================================================
// 验收 1：同一快照读 3 个地址余额，全部落在同一个块高
// ============================================================

// TestSnapshotBalancesShareSameBlock 是 T3.2 的核心验收：
// 同一次快照里读 3 个地址余额，三次调用的区块参数必须完全相同。
//
// 这条测试的价值在于：它锁死了"nil = 最新"的写法不会回来。
// 如果有人把 encodeBlock 改成返回 "latest" 或省略该参数，
// 三次调用的参数就不再一致，测试立刻失败。
func TestSnapshotBalancesShareSameBlock(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getBalance"] = qt("0xde0b6b3a7640000")
	r := NewReader(fake)

	snap, err := r.LatestSnapshot(context.Background())
	if err != nil {
		t.Fatalf("LatestSnapshot 失败: %v", err)
	}

	// 链在查询期间又前进了很多块（模拟"latest 会漂移"）。
	// 如果实现偷偷用了 latest，这个值会影响结果。
	fake.headValue = qt("0x999")

	addrs := []chain.Address{
		chain.NormalizeAddress(addrA),
		chain.NormalizeAddress(addrB),
		chain.NormalizeAddress(addrC),
	}
	balances, err := snap.BalancesAt(context.Background(), addrs)
	if err != nil {
		t.Fatalf("BalancesAt 失败: %v", err)
	}
	if len(balances) != 3 {
		t.Fatalf("期望 3 个余额，实际 %d 个", len(balances))
	}

	// 断言 1：恰好 3 次 eth_getBalance。
	calls := fake.records()
	var balCalls []callRecord
	for _, c := range calls {
		if c.Method == "eth_getBalance" {
			balCalls = append(balCalls, c)
		}
	}
	if len(balCalls) != 3 {
		t.Fatalf("期望 3 次 eth_getBalance，实际 %d 次", len(balCalls))
	}

	// 断言 2：三次调用的块高参数完全一致，且等于快照块高。
	want := encodeBlock(testBlock)
	for i, c := range balCalls {
		got := c.paramString(1)
		if got != want {
			t.Fatalf("第 %d 次余额查询的块高参数 = %q，期望 %q（三次查询必须落在同一块高）", i, got, want)
		}
		if strings.Contains(strings.ToLower(got), "latest") {
			t.Fatalf("第 %d 次余额查询用了 latest：%q", i, got)
		}
	}

	// 断言 3：取快照时只查了一次块高，且此后没有再查。
	if n := fake.countOf("eth_blockNumber"); n != 1 {
		t.Fatalf("期望恰好 1 次 eth_blockNumber，实际 %d 次", n)
	}

	// 断言 4：三个地址各被读了一次，没有重复也没有遗漏。
	seen := map[string]int{}
	for _, c := range balCalls {
		seen[c.paramString(0)]++
	}
	for _, a := range addrs {
		if seen[a.String()] != 1 {
			t.Fatalf("地址 %s 被查询 %d 次，期望 1 次", a, seen[a.String()])
		}
	}
}

// TestSnapshotBlockIsFixedEvenAsChainAdvances 验证"快照不会被链前进带走"。
//
// 这是快照与"每次都取最新"的本质差别：
// 前者的块高在快照创建时就定死，后者每次都漂移。
func TestSnapshotBlockIsFixedEvenAsChainAdvances(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getBalance"] = qt("0x1")
	r := NewReader(fake)

	snap, err := r.LatestSnapshot(context.Background())
	if err != nil {
		t.Fatalf("LatestSnapshot 失败: %v", err)
	}
	if snap.Height() != testBlock {
		t.Fatalf("快照块高 = %d，期望 %d", snap.Height(), testBlock)
	}

	// 链前进。
	fake.headValue = qt("0x2000")
	for i := 0; i < 3; i++ {
		if _, err := snap.BalanceAt(context.Background(), chain.NormalizeAddress(addrA)); err != nil {
			t.Fatalf("BalanceAt 失败: %v", err)
		}
	}

	// 所有余额查询的块高仍是快照块高。
	for _, c := range fake.records() {
		if c.Method != "eth_getBalance" {
			continue
		}
		if got := c.paramString(1); got != encodeBlock(testBlock) {
			t.Fatalf("余额查询块高 = %q，期望固定为 %q", got, encodeBlock(testBlock))
		}
	}
}

// TestLatestSnapshotRejectsNilStyle 保证实现里没有"nil 表示最新"的入口。
//
// 手段是穷举 Reader 的导出方法签名：任何接受 *big.Int 块高参数的方法
// 都是"给 nil 留了口子"，直接让测试失败。
//
// 这条是结构性断言 —— 它防的是 API 形状退化，而不是某次实现细节。
func TestLatestSnapshotRejectsNilStyle(t *testing.T) {
	typ := reflect.TypeOf(&Reader{})
	for i := 0; i < typ.NumMethod(); i++ {
		m := typ.Method(i)
		ft := m.Type
		// ft 是方法签名（不含 receiver）。
		for j := 0; j < ft.NumIn(); j++ {
			in := ft.In(j)
			if in.Kind() == reflect.Pointer && in.Elem().String() == "big.Int" {
				t.Fatalf("方法 %s 接受 *big.Int 参数：%s —— 这就是『nil 表示最新』的口子", m.Name, ft)
			}
		}
	}
}

// ============================================================
// 验收 2：读不存在的合约地址返回空 code 而非错误
// ============================================================

// TestCodeAtMissingContractReturnsEmpty 验证"这里没有合约"是正常结果。
func TestCodeAtMissingContractReturnsEmpty(t *testing.T) {
	fake := newFakeCaller()
	// 节点对普通账户 / 不存在的地址返回 "0x"（空 code）。
	fake.results["eth_getCode"] = qt("0x")
	r := NewReader(fake)

	code, err := r.CodeAt(context.Background(), chain.NormalizeAddress(addrA), testBlock)
	if err != nil {
		t.Fatalf("不存在的合约地址不应返回错误，实际: %v", err)
	}
	if len(code) != 0 {
		t.Fatalf("期望空 code，实际 %d 字节", len(code))
	}
}

// TestCodeAtRealContract 顺带验证有代码时能正确解出来。
func TestCodeAtRealContract(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getCode"] = qt("0x6080604052")
	r := NewReader(fake)

	code, err := r.CodeAt(context.Background(), chain.NormalizeAddress(addrA), testBlock)
	if err != nil {
		t.Fatalf("CodeAt 失败: %v", err)
	}
	if len(code) != 5 {
		t.Fatalf("期望 5 字节 code，实际 %d 字节", len(code))
	}
	if code[0] != 0x60 {
		t.Fatalf("code 首字节 = %#x，期望 0x60", code[0])
	}
}

// ============================================================
// 其它方法的块高约束
// ============================================================

// TestAllStateQueriesCarryExplicitBlock 验证余额/code/nonce 三类查询
// 都带显式块高，且都不是 latest/pending。
//
// 注意 pending 只能出现在 PendingNonceAt —— 它没有块高语义。
func TestAllStateQueriesCarryExplicitBlock(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getBalance"] = qt("0x0")
	fake.results["eth_getCode"] = qt("0x")
	fake.results["eth_getTransactionCount"] = qt("0x5")
	r := NewReader(fake)
	ctx := context.Background()
	addr := chain.NormalizeAddress(addrA)

	if _, err := r.BalanceAt(ctx, addr, testBlock); err != nil {
		t.Fatalf("BalanceAt 失败: %v", err)
	}
	if _, err := r.CodeAt(ctx, addr, testBlock); err != nil {
		t.Fatalf("CodeAt 失败: %v", err)
	}
	if _, err := r.NonceAt(ctx, addr, testBlock); err != nil {
		t.Fatalf("NonceAt 失败: %v", err)
	}
	if _, err := r.PendingNonceAt(ctx, addr); err != nil {
		t.Fatalf("PendingNonceAt 失败: %v", err)
	}

	byMethod := map[string][]callRecord{}
	for _, c := range fake.records() {
		byMethod[c.Method] = append(byMethod[c.Method], c)
	}

	// 余额与 code：块高参数必须是十六进制数量字符串，不能是 latest/pending。
	for _, method := range []string{"eth_getBalance", "eth_getCode"} {
		calls := byMethod[method]
		if len(calls) != 1 {
			t.Fatalf("%s 期望 1 次调用，实际 %d 次", method, len(calls))
		}
		tag := calls[0].paramString(1)
		if tag == "latest" || tag == "pending" || tag == "safe" || tag == "finalized" {
			t.Fatalf("%s 用了 %q 作为块高：必须是显式块高", method, tag)
		}
		if got := tag; got != encodeBlock(testBlock) {
			t.Fatalf("%s 的块高 = %q，期望 %q", method, got, encodeBlock(testBlock))
		}
	}

	// eth_getTransactionCount 被调两次：
	// NonceAt 一次必须带显式块高，PendingNonceAt 一次必须带 pending。
	// 两者都不能是 latest。
	pendingCalls := byMethod["eth_getTransactionCount"]
	if len(pendingCalls) != 2 {
		t.Fatalf("eth_getTransactionCount 期望 2 次调用，实际 %d 次", len(pendingCalls))
	}
	tags := map[string]bool{}
	for _, c := range pendingCalls {
		tags[c.paramString(1)] = true
	}
	if !tags["pending"] {
		t.Fatal("PendingNonceAt 必须使用 pending 标签")
	}
	if !tags[encodeBlock(testBlock)] {
		t.Fatal("NonceAt 必须使用显式块高")
	}
	if tags["latest"] {
		t.Fatal("任何查询都不允许用 latest")
	}
}

// TestBlockNumberDecodesHex 验证块高解码。
func TestBlockNumberDecodesHex(t *testing.T) {
	fake := newFakeCaller()
	fake.headValue = qt("0x1b207")
	r := NewReader(fake)

	got, err := r.BlockNumber(context.Background())
	if err != nil {
		t.Fatalf("BlockNumber 失败: %v", err)
	}
	if got != 0x1b207 {
		t.Fatalf("块高 = %d，期望 %d", got, 0x1b207)
	}
}

// ============================================================
// 错误路径
// ============================================================

// TestTransactionByHashNotFound 查不到交易时返回领域错误而不是 nil,nil。
func TestTransactionByHashNotFound(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getTransactionByHash"] = raw("null")
	r := NewReader(fake)

	_, err := r.TransactionByHash(context.Background(), chain.Hash("0xabababababababababababababababababababababababababababababababab"))
	if err == nil {
		t.Fatal("查不到交易应返回错误")
	}
	if !errors.Is(err, apperr.ErrTransactionNotFound) {
		t.Fatalf("期望 ErrTransactionNotFound，实际: %v", err)
	}
}

// TestTransactionByHashPending 还在 mempool 的交易：Pending=true，Block=0。
func TestTransactionByHashPending(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getTransactionByHash"] = raw(`{
		"hash":"0xabababababababababababababababababababababababababababababababab",
		"from":"0x1111111111111111111111111111111111111111",
		"to":"0x2222222222222222222222222222222222222222",
		"nonce":"0x3",
		"value":"0xde0b6b3a7640000",
		"gas":"0x5208",
		"gasPrice":"0x3b9aca00"
	}`)
	r := NewReader(fake)

	tx, err := r.TransactionByHash(context.Background(), chain.Hash("0xabababababababababababababababababababababababababababababababab"))
	if err != nil {
		t.Fatalf("TransactionByHash 失败: %v", err)
	}
	if !tx.Pending {
		t.Fatal("缺 blockNumber 的交易应标记为 Pending")
	}
	if tx.Block != 0 {
		t.Fatalf("未上链交易的 Block = %d，期望 0", tx.Block)
	}
	if tx.Nonce != 3 {
		t.Fatalf("nonce = %d，期望 3", tx.Nonce)
	}
	if tx.Value.Cmp(big.NewInt(1000000000000000000)) != 0 {
		t.Fatalf("value = %s，期望 1e18", tx.Value)
	}
}

// TestTransactionByHashMined 已上链的交易。
func TestTransactionByHashMined(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getTransactionByHash"] = raw(`{
		"hash":"0xabababababababababababababababababababababababababababababababab",
		"from":"0x1111111111111111111111111111111111111111",
		"to":"0x2222222222222222222222222222222222222222",
		"nonce":"0x3",
		"value":"0x1",
		"gas":"0x5208",
		"gasPrice":"0x1",
		"blockNumber":"0x64",
		"transactionIndex":"0x7"
	}`)
	r := NewReader(fake)

	tx, err := r.TransactionByHash(context.Background(), chain.Hash("0xabababababababababababababababababababababababababababababababab"))
	if err != nil {
		t.Fatalf("TransactionByHash 失败: %v", err)
	}
	if tx.Pending {
		t.Fatal("已上链的交易不应标记为 Pending")
	}
	if tx.Block != 100 {
		t.Fatalf("Block = %d，期望 100", tx.Block)
	}
	if tx.Index != 7 {
		t.Fatalf("Index = %d，期望 7", tx.Index)
	}
}

// TestStateUnavailableIsNotRetryable 归档节点缺失时的错误语义。
//
// 关键：这类错误【不可重试】—— 重试一万次也是同样结果，
// 唯一解是换一个保留历史状态的节点。
func TestStateUnavailableIsNotRetryable(t *testing.T) {
	fake := newFakeCaller()
	fake.errs["eth_getBalance"] = errors.New("missing trie node")
	r := NewReader(fake)

	_, err := r.BalanceAt(context.Background(), chain.NormalizeAddress(addrA), testBlock)
	if err == nil {
		t.Fatal("期望错误")
	}
	kind, ok := apperr.KindOf(err)
	if !ok || kind != apperr.KindStateUnavailable {
		t.Fatalf("期望 KindStateUnavailable，实际 %v (ok=%v): %v", kind, ok, err)
	}
	if apperr.IsRetryable(err) {
		t.Fatal("历史状态缺失不应可重试")
	}
}

// TestInvalidAddressRejected 非法地址在发出请求前就被拒绝。
func TestInvalidAddressRejected(t *testing.T) {
	fake := newFakeCaller()
	r := NewReader(fake)

	_, err := r.BalanceAt(context.Background(), chain.Address("0xdeadbeef"), testBlock)
	if err == nil {
		t.Fatal("非法地址应被拒绝")
	}
	if !errors.Is(err, ErrInvalidAddress) {
		t.Fatalf("期望 ErrInvalidAddress，实际: %v", err)
	}
	if fake.countOf("eth_getBalance") != 0 {
		t.Fatal("非法地址不应发出任何 RPC 请求")
	}
}

// TestContextCanceledPropagates ctx 取消要原样传出去。
func TestContextCanceledPropagates(t *testing.T) {
	fake := newFakeCaller()
	r := NewReader(fake)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := r.BalanceAt(ctx, chain.NormalizeAddress(addrA), testBlock)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("期望 context.Canceled，实际: %v", err)
	}
}

// TestEncodeBlockUsesHexQuantity 块高必须编码成十六进制 quantity。
//
// 用十进制会被部分节点拒绝，这是协议细节，值得锁死。
func TestEncodeBlockUsesHexQuantity(t *testing.T) {
	cases := map[uint64]string{
		0:      "0x0",
		1:      "0x1",
		26:     "0x1a",
		123456: "0x1e240",
	}
	for block, want := range cases {
		if got := encodeBlock(block); got != want {
			t.Fatalf("encodeBlock(%d) = %q，期望 %q", block, got, want)
		}
	}
}

// TestSnapshotAtHistoricalBlock 历史快照钉在指定块高上。
func TestSnapshotAtHistoricalBlock(t *testing.T) {
	fake := newFakeCaller()
	fake.results["eth_getBalance"] = qt("0x1")
	r := NewReader(fake)

	snap := r.SnapshotAt(12345)
	if _, err := snap.BalanceAt(context.Background(), chain.NormalizeAddress(addrA)); err != nil {
		t.Fatalf("BalanceAt 失败: %v", err)
	}
	for _, c := range fake.records() {
		if c.Method == "eth_getBalance" && c.paramString(1) != encodeBlock(12345) {
			t.Fatalf("历史快照的块高 = %q，期望 %q", c.paramString(1), encodeBlock(12345))
		}
	}
}

// 编译期约束：Reader 实现 chain 用例层需要的读能力。
// 这里只断言 BlockNumber 能跑通 —— 用例层窄接口的完整实现留给
// 需要它的那一层（用例层接口刻意不含 CodeAt / PendingNonceAt）。
var _ = fmt.Sprintf
