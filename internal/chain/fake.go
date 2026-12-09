// 本文件提供 Client 的测试桩（fake）。
//
// # fake 的三个必备能力
//
//  1. **可注入延迟**：模拟节点慢/超时。延迟必须可被 ctx 打断，
//     否则测试里一个挂死的 fake 会让整包测试永远跑不完。
//  2. **可注入错误**：模拟节点故障、限流、余额不足等。
//  3. **可脚本化返回序列**：同一方法连续多次调用返回不同结果
//     （例如第 1 次成功、第 2 次超时、第 3 次再成功），
//     这是"重试逻辑"和"断线重连"类测试的刚需。
//
// # 序列语义
//
// 每个脚本是一个 []Step 序列（见 Step）。第 n 次调用取第 n 个 Step；
// 序列耗尽后【重复最后一个 Step】（而不是报错，也不是返回零值）。
// 「重复最后一个」的好处：只写两个 Step 就能表达
// 「先失败一次，之后永远成功」这种最常见的重试场景。
//
// # 并发安全
//
// fake 会被业务代码从多个 goroutine 调用（订阅 + 拉取并行），
// 因此所有状态都受 sync.Mutex 保护。
//
// # 不做什么
//
// fake 不试图模拟 go-ethereum 的行为细节（比如 log 的 topics 布局）。
// 它只模拟【用例层接口承诺的语义】。需要测试解码逻辑时，
// 用 internal/evm 的测试数据直接构造日志，而不是靠 fake 复刻链上数据结构。
package chain

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"time"
)

// Step 是脚本中的一步：一次调用的结果（值或错误）。
//
// Value 为零值表示"这一步没有值"，Err 非 nil 时 Value 被忽略。
type Step[T any] struct {
	Value T
	Err   error
}

// Ok 返回一个成功步骤。
func Ok[T any](v T) Step[T] { return Step[T]{Value: v} }

// Fail 返回一个失败步骤。
func Fail[T any](err error) Step[T] { return Step[T]{Err: err} }

// 常用的预置错误，方便测试里写 errors.Is 断言。
var (
	// ErrFakeTimeout 表示模拟的节点超时。
	ErrFakeTimeout = errors.New("chain/fake: timeout")
	// ErrFakeUnavailable 表示模拟的节点不可用。
	ErrFakeUnavailable = errors.New("chain/fake: node unavailable")
)

// fakeState 是所有脚本共用的状态容器。
type fakeState[T any] struct {
	mu    sync.Mutex
	steps []Step[T]
	idx   int
}

func (s *fakeState[T]) next() Step[T] {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.steps) == 0 {
		return Step[T]{}
	}
	i := s.idx
	if i >= len(s.steps) {
		// 序列耗尽：重复最后一步。
		i = len(s.steps) - 1
	} else {
		s.idx++
	}
	return s.steps[i]
}

// Fake 是 Client 的测试实现。
//
// 零值不可直接用：至少要给出至少一个方法的脚本，否则所有方法返回零值。
// 推荐用 NewFake 构造。
type Fake struct {
	headState     fakeState[uint64]
	balanceState  fakeState[*big.Int]
	transferState fakeState[[]Transfer]

	// HeadDelay / BalanceDelay / TransfersDelay / SubscribeDelay 是各方法的注入延迟。
	//
	// 延迟在 ctx 取消时立即返回 ctx.Err()，不会硬等。
	HeadDelay      time.Duration
	BalanceDelay   time.Duration
	TransfersDelay time.Duration
	SubscribeDelay time.Duration

	// SubscribeEvents 是订阅建立后按序推送到 channel 的事件。
	//
	// 为空则订阅 channel 建立后立即关闭（表示"没有更多事件"）。
	SubscribeEvents []Transfer

	// SubscribeErr 是建立订阅时返回的错误（非 nil 则不建立订阅）。
	SubscribeErr error

	// mu 保护调用计数与调用记录。
	mu       sync.Mutex
	calls    []Call
	headSeq  int
	balSeq   int
	transSeq int
}

// Call 记录一次对 fake 的调用，用于断言"实现层确实传了正确的参数"。
type Call struct {
	// Method 是方法名。
	Method string
	// Block 是 Balance / Transfers 使用的区块高度。
	Block uint64
	// Addr 是 Balance 使用的地址。
	Addr Address
	// Query 是 Transfers / SubscribeTransfers 使用的筛选条件。
	Query TransferQuery
}

// NewFake 用给定的脚本创建一个 fake。
//
// 每个参数是一个 Step 序列；传 nil 表示该方法始终返回零值（无错误）。
func NewFake(
	head []Step[uint64],
	balances []Step[*big.Int],
	transfers []Step[[]Transfer],
) *Fake {
	return &Fake{
		headState:     fakeState[uint64]{steps: head},
		balanceState:  fakeState[*big.Int]{steps: balances},
		transferState: fakeState[[]Transfer]{steps: transfers},
	}
}

// WithHeadScript 设置 Head 的返回序列。
func (f *Fake) WithHeadScript(steps ...Step[uint64]) *Fake {
	f.headState.mu.Lock()
	f.headState.steps = steps
	f.headState.idx = 0
	f.headState.mu.Unlock()
	return f
}

// WithBalanceScript 设置 Balance 的返回序列。
func (f *Fake) WithBalanceScript(steps ...Step[*big.Int]) *Fake {
	f.balanceState.mu.Lock()
	f.balanceState.steps = steps
	f.balanceState.idx = 0
	f.balanceState.mu.Unlock()
	return f
}

// WithTransfersScript 设置 Transfers 的返回序列。
func (f *Fake) WithTransfersScript(steps ...Step[[]Transfer]) *Fake {
	f.transferState.mu.Lock()
	f.transferState.steps = steps
	f.transferState.idx = 0
	f.transferState.mu.Unlock()
	return f
}

// sleep 按注入延迟等待，但响应 ctx 取消。
//
// 用 select 而不是 time.Sleep：time.Sleep 不理会 ctx，
// 一个被取消的请求仍会睡满整个延迟，测试会平白变慢。
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		// 即使延迟为 0，也要检查 ctx 是否已取消，
		// 否则"已取消的 ctx 立刻返回成功"这种不一致会出现。
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Head 实现 Client。
func (f *Fake) Head(ctx context.Context) (uint64, error) {
	f.mu.Lock()
	f.headSeq++
	f.calls = append(f.calls, Call{Method: "Head"})
	f.mu.Unlock()

	if err := sleep(ctx, f.HeadDelay); err != nil {
		return 0, err
	}
	step := f.headState.next()
	return step.Value, step.Err
}

// Balance 实现 Client。
func (f *Fake) Balance(ctx context.Context, addr Address, block uint64) (*big.Int, error) {
	f.mu.Lock()
	f.balSeq++
	f.calls = append(f.calls, Call{Method: "Balance", Addr: addr, Block: block})
	f.mu.Unlock()

	if err := sleep(ctx, f.BalanceDelay); err != nil {
		return nil, err
	}
	step := f.balanceState.next()
	return step.Value, step.Err
}

// Transfers 实现 Client。
func (f *Fake) Transfers(ctx context.Context, q TransferQuery) ([]Transfer, error) {
	f.mu.Lock()
	f.transSeq++
	f.calls = append(f.calls, Call{Method: "Transfers", Query: q})
	f.mu.Unlock()

	if err := sleep(ctx, f.TransfersDelay); err != nil {
		return nil, err
	}
	step := f.transferState.next()
	return step.Value, step.Err
}

// SubscribeTransfers 实现 Client。
//
// 行为：延迟后返回 channel；channel 里按序推送 SubscribeEvents，
// 推送完毕后关闭 channel。ctx 取消时 channel 立即关闭且不再推送。
//
// 这里用一个 goroutine 完成推送，符合真实实现"订阅由独立 goroutine 维护"的形状，
// 也让用例层的"ctx 取消后读取循环能退出"这一行为可被测试。
func (f *Fake) SubscribeTransfers(ctx context.Context, q TransferQuery) (<-chan Transfer, error) {
	f.mu.Lock()
	f.calls = append(f.calls, Call{Method: "SubscribeTransfers", Query: q})
	f.mu.Unlock()

	if err := sleep(ctx, f.SubscribeDelay); err != nil {
		return nil, err
	}
	if f.SubscribeErr != nil {
		return nil, f.SubscribeErr
	}

	events := f.SubscribeEvents
	ch := make(chan Transfer)
	go func() {
		defer close(ch)
		for _, ev := range events {
			select {
			case <-ctx.Done():
				return
			case ch <- ev:
			}
		}
	}()
	return ch, nil
}

// Calls 返回已记录的调用序列（副本）。
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Call, len(f.calls))
	copy(out, f.calls)
	return out
}

// CallCount 返回某方法被调用的次数。
func (f *Fake) CallCount(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.Method == method {
			n++
		}
	}
	return n
}

// HeadCalls 返回 Head 的调用次数。
func (f *Fake) HeadCalls() int { return f.CallCount("Head") }

// BalanceCalls 返回 Balance 的调用次数。
func (f *Fake) BalanceCalls() int { return f.CallCount("Balance") }

// TransfersCalls 返回 Transfers 的调用次数。
func (f *Fake) TransfersCalls() int { return f.CallCount("Transfers") }

// Reset 清空调用记录与脚本游标（便于一个 fake 在多个用例间复用）。
func (f *Fake) Reset() {
	f.mu.Lock()
	f.calls = nil
	f.mu.Unlock()

	f.headState.mu.Lock()
	f.headState.idx = 0
	f.headState.mu.Unlock()

	f.balanceState.mu.Lock()
	f.balanceState.idx = 0
	f.balanceState.mu.Unlock()

	f.transferState.mu.Lock()
	f.transferState.idx = 0
	f.transferState.mu.Unlock()
}

// 编译期约束：fake 必须满足用例层接口。
var _ Client = (*Fake)(nil)
