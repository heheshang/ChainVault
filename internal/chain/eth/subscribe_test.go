package eth

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"go.uber.org/goleak"

	"github.com/kiven/chain/vault/internal/chain"
)

// ============================================================
// 测试用的假节点
// ============================================================

// fakeSubscription 模拟 ethereum.Subscription。
//
// 关键点：Err() 返回的 channel 必须【能被写入】——
// 真实的 go-ethereum 在连接断开时往里写一个错误。
// 一个只会"返回但永远不写"的假订阅会让重连逻辑永远测不到。
type fakeSubscription struct {
	errCh chan error

	mu           sync.Mutex
	unsubCount   int
	errConsumed  bool
	closedChOnce sync.Once
}

func newFakeSubscription() *fakeSubscription {
	return &fakeSubscription{errCh: make(chan error, 1)}
}

// Unsubscribe 模拟退订：关闭 Err channel（与真实实现一致）。
func (s *fakeSubscription) Unsubscribe() {
	s.mu.Lock()
	s.unsubCount++
	s.mu.Unlock()
	s.closedChOnce.Do(func() { close(s.errCh) })
}

// Err 返回错误 channel。
func (s *fakeSubscription) Err() <-chan error { return s.errCh }

// fail 模拟连接断开：往 Err channel 写一个错误。
func (s *fakeSubscription) fail(err error) {
	select {
	case s.errCh <- err:
	default:
	}
}

// failAndClose 模拟「连接断开且订阅结束」。
func (s *fakeSubscription) failAndClose(err error) {
	s.fail(err)
	s.closedChOnce.Do(func() { close(s.errCh) })
}

// unsubCalls 返回退订次数。
func (s *fakeSubscription) unsubCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unsubCount
}

// fakeSource 模拟一条节点连接。
type fakeSource struct {
	subs chan *fakeSubscription

	closed atomic.Bool
	closeN atomic.Int64

	// ch 是最近一次订阅时传给 SubscribeFilterLogs 的日志 channel。
	// 节点推送日志就是往它写。
	ch atomic.Value // chan<- types.Log

	// query 记录本连接上收到的过滤条件（用于断言地址与 topics）。
	query atomic.Value // ethereum.FilterQuery
}

// newFakeSource 创建一个假连接。
func newFakeSource() *fakeSource {
	return &fakeSource{subs: make(chan *fakeSubscription, 8)}
}

// SubscribeFilterLogs 实现 LogSource。
func (s *fakeSource) SubscribeFilterLogs(ctx context.Context, query ethereum.FilterQuery, ch chan<- types.Log) (ethereum.Subscription, error) {
	s.query.Store(query)
	s.ch.Store(ch)
	sub := newFakeSubscription()
	select {
	case s.subs <- sub:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return sub, nil
}

// push 模拟节点推送一条日志。
func (s *fakeSource) push(lg types.Log) {
	v, ok := s.ch.Load().(chan<- types.Log)
	if !ok {
		return
	}
	v <- lg
}

// Close 实现 LogSource。
func (s *fakeSource) Close() {
	s.closed.Store(true)
	s.closeN.Add(1)
}

// fakeDialer 模拟拨号器：可以脚本化「前 N 次失败」与「每次给不同的连接」。
type fakeDialer struct {
	mu sync.Mutex
	// sources 是按顺序返回的连接。
	sources []*fakeSource
	// dialErrs 是按顺序返回的拨号错误。
	dialErrs []error
	// dialCalls 记录拨号次数。
	dialCalls int
	// blockFirst 阻塞第一次拨号直到被放行（用于构造「连接建立中」的时序）。
	blockFirst chan struct{}
}

func (d *fakeDialer) Dial(ctx context.Context) (LogSource, error) {
	d.mu.Lock()
	idx := d.dialCalls
	d.dialCalls++
	d.mu.Unlock()

	if idx == 0 && d.blockFirst != nil {
		select {
		case <-d.blockFirst:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if idx < len(d.dialErrs) && d.dialErrs[idx] != nil {
		return nil, d.dialErrs[idx]
	}
	if idx < len(d.sources) && d.sources[idx] != nil {
		return d.sources[idx], nil
	}
	// 之后复用最后一个连接（模拟节点恢复后一直可用）。
	if len(d.sources) > 0 {
		return d.sources[len(d.sources)-1], nil
	}
	return nil, errors.New("fake dialer: no source")
}

func (d *fakeDialer) calls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dialCalls
}

// ============================================================
// 测试辅助
// ============================================================

// testAddr 是一个合法的 EIP-55 地址。
const testAddr = "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"

// transferLog 构造一条 ERC-20 Transfer 日志。
func transferLog(token, from, to common.Address, value *big.Int, block uint64) types.Log {
	data := make([]byte, 32)
	value.FillBytes(data)

	fromTopic := common.BytesToHash(from.Bytes())
	toTopic := common.BytesToHash(to.Bytes())

	return types.Log{
		Address:     token,
		Topics:      []common.Hash{transferEventIDForTest(), fromTopic, toTopic},
		Data:        data,
		BlockNumber: block,
	}
}

// transferEventIDForTest 返回 Transfer 事件签名哈希。
func transferEventIDForTest() common.Hash {
	return common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
}

// waitFor 轮询等待条件成立，超时则失败。
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("等待超时: %s", msg)
}

// ============================================================
// 退避计算
// ============================================================

func TestSubscriber_Backoff(t *testing.T) {
	s := NewSubscriber(nil, SubscribeConfig{
		BaseBackoff: 100 * time.Millisecond,
		MaxBackoff:  1 * time.Second,
	})

	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 1, want: 100 * time.Millisecond},
		{attempt: 2, want: 200 * time.Millisecond},
		{attempt: 3, want: 400 * time.Millisecond},
		{attempt: 4, want: 800 * time.Millisecond},
		{attempt: 5, want: 1 * time.Second}, // 被 MaxBackoff 截断
		{attempt: 9, want: 1 * time.Second},
	}

	for _, tt := range tests {
		got := s.backoff(tt.attempt)
		if got != tt.want {
			t.Fatalf("backoff(%d) = %s, want %s", tt.attempt, got, tt.want)
		}
	}
}

// ============================================================
// 断线自动重订阅
// ============================================================

// TestSubscriber_ResubscribesAfterDisconnect 验证断线后自动重订阅。
//
// 场景：第一次连接订阅成功后，节点断开（sub.Err() 收到错误），
// 客户端应当退避、重新拨号、重新订阅，并且事件又能收到了。
//
// 这条测试同时验证了「sub.Err() 被消费」——
// 如果不读 Err()，客户端根本不会知道断了，也就永远不会重连。
func TestSubscriber_ResubscribesAfterDisconnect(t *testing.T) {
	src1 := newFakeSource()
	src2 := newFakeSource()
	dialer := &fakeDialer{sources: []*fakeSource{src1, src2}}

	s := NewSubscriber(dialer, SubscribeConfig{
		BaseBackoff: 5 * time.Millisecond,
		MaxBackoff:  20 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := make(chan types.Log, 8)
	done := make(chan error, 1)
	go func() {
		done <- s.Run(ctx, BuildTransferQuery(nil), out)
	}()

	// 等第一次订阅建立。
	var sub1 *fakeSubscription
	select {
	case sub1 = <-src1.subs:
	case <-time.After(2 * time.Second):
		t.Fatal("第一次订阅未建立")
	}

	// 模拟节点断开：往 Err channel 写一个错误。
	sub1.fail(errors.New("websocket: connection closed"))

	// 等第二次订阅建立（自动重订阅）。
	select {
	case <-src2.subs:
	case <-time.After(2 * time.Second):
		t.Fatalf("未自动重订阅（拨号次数=%d）", dialer.calls())
	}

	if dialer.calls() < 2 {
		t.Fatalf("拨号次数应当 >= 2，实际 %d", dialer.calls())
	}
	if got := s.ReconnectCount(); got < 1 {
		t.Fatalf("重连次数应当 >= 1，实际 %d", got)
	}
	if d := s.LastRetryDelay(); d <= 0 {
		t.Fatalf("重连间隔应当 > 0，实际 %s", d)
	}

	// 第二次订阅应当还能收到日志。
	lg := transferLog(common.HexToAddress(testAddr),
		common.HexToAddress(testAddr),
		common.HexToAddress(testAddr),
		big.NewInt(1000), 1)
	src2.push(lg)

	select {
	case got := <-out:
		if got.TxHash != lg.TxHash {
			t.Fatalf("收到的日志不对: %v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("重连后未收到日志")
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("期望 context.Canceled，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未在取消后退出")
	}
}

// ============================================================
// ctx 取消后 goroutine 全部退出
// ============================================================

// TestSubscriber_CancelExitsAllGoroutines 验证 ctx 取消后 goroutine 全部退出。
//
// 两条断言：
//  1. Run 返回（用 WaitGroup 内部保证：wg.Wait 在 Run 的 defer 里）；
//  2. goleak.VerifyNone 确认没有残留 goroutine。
//
// goleak 的价值在于它能抓到「函数返回了但 goroutine 还活着」这类
// WaitGroup 断言抓不到的情况 —— 比如 relay 卡在 out <- lg 上。
func TestSubscriber_CancelExitsAllGoroutines(t *testing.T) {
	defer goleak.VerifyNone(t,
		// 测试自身用到的 timer goroutine 忽略掉。
		goleak.IgnoreCurrent(),
	)

	src := newFakeSource()
	dialer := &fakeDialer{sources: []*fakeSource{src}}

	s := NewSubscriber(dialer, SubscribeConfig{
		BaseBackoff: 5 * time.Millisecond,
		MaxBackoff:  20 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan types.Log, 1)
	done := make(chan error, 1)
	go func() {
		done <- s.Run(ctx, BuildTransferQuery(nil), out)
	}()

	// 等订阅建立。
	select {
	case <-src.subs:
	case <-time.After(2 * time.Second):
		t.Fatal("订阅未建立")
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("期望 context.Canceled，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未退出")
	}

	// 订阅应当被退订（否则 Err channel 泄漏）。
	waitFor(t, time.Second, func() bool { return src.closeN.Load() > 0 }, "连接未被关闭")
}

// TestSubscriber_CancelWhileRelayBlocked 验证「下游不消费日志」时取消仍能退出。
//
// 这是最隐蔽的泄漏场景：relay 阻塞在 out <- lg（下游没人读），
// 如果取消路径不主动叫醒它，relay goroutine 会永远挂住。
func TestSubscriber_CancelWhileRelayBlocked(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	src := newFakeSource()
	dialer := &fakeDialer{sources: []*fakeSource{src}}
	s := NewSubscriber(dialer, SubscribeConfig{BaseBackoff: time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	// out 容量为 0 且不消费 —— relay 一定会阻塞在发送上。
	out := make(chan types.Log)
	done := make(chan error, 1)
	go func() {
		done <- s.Run(ctx, BuildTransferQuery(nil), out)
	}()

	select {
	case <-src.subs:
	case <-time.After(2 * time.Second):
		t.Fatal("订阅未建立")
	}

	// 塞一条日志，让 relay 阻塞在发送上。
	src.push(transferLog(common.HexToAddress(testAddr),
		common.HexToAddress(testAddr),
		common.HexToAddress(testAddr),
		big.NewInt(1), 1))
	time.Sleep(20 * time.Millisecond)

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("下游阻塞时取消未退出（relay 泄漏）")
	}
}

// ============================================================
// 业务层订阅：阈值早过滤
// ============================================================

// TestSubscriber_SubscribeTransfers_MinAmountFilter 验证金额阈值过滤。
//
// 阈值：100000 * 10^6 = 100000000000（最小单位整数）。
// 三条日志：刚好达阈值 / 超阈值 / 低于阈值，只有前两条应当被放行。
func TestSubscriber_SubscribeTransfers_MinAmountFilter(t *testing.T) {
	src := newFakeSource()
	dialer := &fakeDialer{sources: []*fakeSource{src}}
	s := NewSubscriber(dialer, SubscribeConfig{BaseBackoff: time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	threshold := mustBigInt("100000000000")
	ch, err := s.SubscribeTransfers(ctx, chain.TransferQuery{MinAmount: threshold})
	if err != nil {
		t.Fatalf("SubscribeTransfers: %v", err)
	}

	// 等订阅建立。
	select {
	case <-src.subs:
	case <-time.After(2 * time.Second):
		t.Fatal("订阅未建立")
	}

	token := common.HexToAddress(testAddr)
	from := common.HexToAddress(testAddr)
	to := common.HexToAddress("0xdAC17F958D2ee523a2206206994597C13D831ec7")

	src.push(transferLog(token, from, to, mustBigInt("100000000000"), 1)) // 刚好达阈值
	src.push(transferLog(token, from, to, mustBigInt("100000000001"), 2)) // 超阈值
	src.push(transferLog(token, from, to, mustBigInt("99999999999"), 3))  // 低于阈值

	var got []chain.Transfer
	for i := 0; i < 2; i++ {
		select {
		case tr := <-ch:
			got = append(got, tr)
		case <-time.After(2 * time.Second):
			t.Fatalf("期望收到 2 条，实际 %d 条", len(got))
		}
	}

	if len(got) != 2 {
		t.Fatalf("期望 2 条转账，实际 %d 条", len(got))
	}
	// 第一条：刚好达阈值 → 放行
	if got[0].Amount.Cmp(mustBigInt("100000000000")) != 0 {
		t.Fatalf("第一条金额不对: %s", got[0].Amount)
	}
	// 第二条：超阈值 → 放行
	if got[1].Amount.Cmp(mustBigInt("100000000001")) != 0 {
		t.Fatalf("第二条金额不对: %s", got[1].Amount)
	}

	// 低于阈值的那条必须【没有】被放行。
	select {
	case tr := <-ch:
		t.Fatalf("低于阈值的转账不应被放行: %s", tr.Amount)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestSubscriber_SubscribeTransfers_ChannelClosedOnCancel 验证取消后 channel 被关闭。
//
// 关闭 channel 的责任在生产者：谁创建 out 谁关闭。
// 消费方读到 closed channel 才知道「不会再有事件了」。
func TestSubscriber_SubscribeTransfers_ChannelClosedOnCancel(t *testing.T) {
	src := newFakeSource()
	dialer := &fakeDialer{sources: []*fakeSource{src}}
	s := NewSubscriber(dialer, SubscribeConfig{BaseBackoff: time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := s.SubscribeTransfers(ctx, chain.TransferQuery{})
	if err != nil {
		t.Fatalf("SubscribeTransfers: %v", err)
	}

	select {
	case <-src.subs:
	case <-time.After(2 * time.Second):
		t.Fatal("订阅未建立")
	}

	cancel()

	select {
	case _, ok := <-ch:
		if ok {
			// 可能先收到零值之外的转账（不太可能，但没有转账推送过）
			// 再读一次确认关闭。
			select {
			case _, ok2 := <-ch:
				if ok2 {
					t.Fatal("channel 未关闭")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("channel 未关闭")
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("channel 未关闭")
	}
}

// mustBigInt 解析十进制字符串为 *big.Int，失败 panic。
func mustBigInt(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		panic("invalid int literal: " + s)
	}
	return v
}

// TestAmountAtLeast_Boundary 锁住链侧早过滤的边界语义。
//
// "达到阈值"含等于：>= 而不是 >。
// 这里的期望值与 internal/monitor.IsLargeTransfer 的表驱动用例一一对应，
// 两处语义必须一致 —— 不一致的表现是「大额告警时灵时不灵」。
func TestAmountAtLeast_Boundary(t *testing.T) {
	threshold := mustBigInt("100000000000") // 100000 * 10^6

	tests := []struct {
		name  string
		value *big.Int
		want  bool
	}{
		{name: "刚好达阈值", value: mustBigInt("100000000000"), want: true},
		{name: "超阈值", value: mustBigInt("100000000001"), want: true},
		{name: "低于阈值", value: mustBigInt("99999999999"), want: false},
		{name: "nil 金额", value: nil, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := amountAtLeast(tt.value, threshold); got != tt.want {
				t.Fatalf("amountAtLeast(%v, %s) = %v, want %v",
					tt.value, threshold, got, tt.want)
			}
		})
	}
}

// ============================================================
// 查询构造
// ============================================================

func TestBuildTransferQuery(t *testing.T) {
	addr := common.HexToAddress(testAddr)
	q := BuildTransferQuery([]common.Address{addr})

	if len(q.Addresses) != 1 || q.Addresses[0] != addr {
		t.Fatalf("地址过滤不正确: %v", q.Addresses)
	}
	if len(q.Topics) != 1 || len(q.Topics[0]) != 1 {
		t.Fatalf("topics 应当只有一个位置（Transfer 事件）: %v", q.Topics)
	}
	if q.Topics[0][0] != transferEventIDForTest() {
		t.Fatalf("topics[0] 应当是 Transfer 事件签名哈希: %s", q.Topics[0][0].Hex())
	}
}

func TestBuildTransferQueryFromChain_RejectsInvalidAddress(t *testing.T) {
	_, err := BuildTransferQueryFromChain([]chain.Address{"0xnotanaddress"})
	if err == nil {
		t.Fatal("非法地址应当被拒绝")
	}
	if !errors.Is(err, ErrInvalidAddress) {
		t.Fatalf("期望 ErrInvalidAddress，实际为 %v", err)
	}
}

func TestBuildQueryFromTransferQuery_TopicPositions(t *testing.T) {
	from := chain.Address(testAddr)
	to := chain.Address("0xdAC17F958D2ee523a2206206994597C13D831ec7")

	// 只按 Recipients 过滤：topics[1] 必须占位（空）。
	q, err := buildQueryFromTransferQuery(chain.TransferQuery{Recipients: []chain.Address{to}})
	if err != nil {
		t.Fatalf("buildQueryFromTransferQuery: %v", err)
	}
	if len(q.Topics) != 3 {
		t.Fatalf("topics 应当占满 3 个位置，实际 %d", len(q.Topics))
	}
	if len(q.Topics[1]) != 0 {
		t.Fatalf("topics[1] 应当是空占位，实际 %v", q.Topics[1])
	}
	if len(q.Topics[2]) != 1 {
		t.Fatalf("topics[2] 应当是 recipients，实际 %v", q.Topics[2])
	}
	// recipients 必须在 topics[2]（to 的位置），不能落到 topics[1]。
	want := common.BytesToHash(common.HexToAddress(string(to)).Bytes())
	if q.Topics[2][0] != want {
		t.Fatalf("topics[2] 应当是 to 地址的右对齐哈希，实际 %s", q.Topics[2][0].Hex())
	}

	// 同时按 Senders 与 Recipients 过滤。
	q2, err := buildQueryFromTransferQuery(chain.TransferQuery{
		Senders:    []chain.Address{from},
		Recipients: []chain.Address{to},
	})
	if err != nil {
		t.Fatalf("buildQueryFromTransferQuery: %v", err)
	}
	if len(q2.Topics) != 3 || len(q2.Topics[1]) != 1 || len(q2.Topics[2]) != 1 {
		t.Fatalf("topics 结构不正确: %v", q2.Topics)
	}
	wantFrom := common.BytesToHash(common.HexToAddress(string(from)).Bytes())
	if q2.Topics[1][0] != wantFrom {
		t.Fatalf("topics[1] 应当是 from 地址的右对齐哈希，实际 %s", q2.Topics[1][0].Hex())
	}
}
