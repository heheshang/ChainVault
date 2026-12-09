// 本文件实现 eth 包的批量状态读取（T3.3）。
//
// # 为什么需要批量
//
// 逐个调 100 个地址的余额 = 100 次 HTTP 往返。批量 = 1 次往返。
// 在网络往返占主导的场景（本项目正是：节点在远端、RTT 1~100ms），
// "砍调用次数"的收益远大于"优化单次调用"——这正是文档 12.1
// 那句"先砍调用次数，再谈单次速度"的含义（详见文末自问）。
//
// # 为什么不能"一个批次塞 1000 个"
//
// 批量不是越大越好：
//
//   - 响应体线性膨胀，会撞节点的响应体上限 / 网关的 body size 限制。
//   - 单个慢元素拖垮整批（队头阻塞）。
//   - 一次失败要重发整批，批越大浪费越多。
//
// 所以批次大小可配（默认 100），并对响应体设了硬上限。
//
// # 逐元素错误：BatchElem.Error 必须逐个看
//
// BatchCallContext 返回 nil 只代表【整批的传输层】没问题，
// 不代表每个元素都成功。元素级失败（比如某个地址的历史状态
// 被裁剪）必须逐个检查，否则会把失败读成"余额是 0"。
//
// 本包把这类失败汇总成一个 *BalanceError，里面逐个列出
// 是哪个地址失败了、失败原因是什么，并同时返回成功的那些余额，
// 让调用方能区分"这个地址查不到"和"这个地址真的是 0 余额"。
//
// # 自问：为什么"先砍调用次数，再谈单次速度"顺序不能反
//
// 文档 12.1 说"优化先砍调用次数，再谈单次速度"。顺序不能反，
// 因为两者的收益上限差了一个量级，而且砍调用次数的收益【不依赖】
// 单次调用有多快。
//
// 逐个调 100 个地址 = 100 次往返。批量 = 1 次往返。
// 这时候哪怕单次调用从 100ms 优化到 50ms（快 2 倍），
// 总耗时也只是 100×100ms → 100×50ms；
// 而砍调用次数是 100×100ms → 1×100ms（快 100 倍）。
//
// 更根本的原因是【乘法关系】：
//
//	总耗时 ≈ 调用次数 × 单次耗时
//
// 砍调用次数是把系数从 100 降到 1；优化单次耗时是把这个系数里的
// 因子从 100ms 降到 50ms。在乘法里，先砍系数永远收益更大。
//
// 反过来做会怎样？先把单次耗时从 100ms 压到 50ms，花了大量精力，
// 结果批量一上，100 次往返变 1 次 —— 那 50ms 的优化成果被完全淹没：
// 总耗时从 1×100ms = 100ms，变成 1×50ms = 50ms，但基数已经从
// 100×100ms = 10000ms 掉下来了。收益被前面的动作吃掉了。
//
// 一句话：乘法里先砍大的因子。反过来做等于先优化 1% 的部分，
// 再去优化 99% 的部分 —— 而且后者会推翻前者的收益。
package eth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/ethereum/go-ethereum/common/hexutil"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/rpc"
)

// ============================================================
// 批量能力抽象
// ============================================================

// BatchElem 是批量请求里的一个调用。
//
// 与 rpc.BatchElem 字段一一对应，但定义在 eth 包内，
// 让 eth 的接口不依赖传输层的具体类型（与 Caller 同理）。
type BatchElem struct {
	// Method 是 JSON-RPC 方法名。
	Method string
	// Params 是调用参数，必须可 JSON 序列化。
	Params []any
	// Result 是该调用的原始结果。
	Result json.RawMessage
	// Err 是该调用自己的错误。
	Err error
}

// BatchCaller 是本包依赖的最小批量 JSON-RPC 能力。
//
// 由 internal/rpc.Client 实现（带两级限流、整批退避重试、错误翻译）。
// 抽成接口是为了让测试能注入"某个元素会失败"的 fake，
// 从而断言"能定位到具体是哪个地址失败"这条验收。
type BatchCaller interface {
	// BatchCallContext 发起一次批量调用。
	//
	// 返回 nil 只代表整批传输层成功；元素级错误在各 elems[i].Err。
	BatchCallContext(ctx context.Context, elems []*BatchElem) error
}

// rpcBatchCaller 把 *rpc.Client 适配成 eth.BatchCaller。
//
// 放在 eth 包而不是 rpc 包，是因为依赖方向要单一：
// rpc 不该知道 eth 的存在（rpc 是更底层的传输层）。
type rpcBatchCaller struct {
	client *rpc.Client
}

// NewBatchCaller 把 *rpc.Client 适配成 eth.BatchCaller。
func NewBatchCaller(client *rpc.Client) BatchCaller {
	return &rpcBatchCaller{client: client}
}

// BatchCallContext 转发到 rpc.Client.BatchCallContext，并搬运元素级结果。
func (a *rpcBatchCaller) BatchCallContext(ctx context.Context, elems []*BatchElem) error {
	if a.client == nil {
		err := errors.New("eth: batch caller has no rpc client")
		for _, e := range elems {
			if e != nil {
				e.Err = err
			}
		}
		return err
	}
	// rpcElems 与 rpcIdx 一一对应：rpcIdx[k] 是 rpcElems[k] 在 elems 里的下标。
	//
	// 这层映射必须显式记下来，不能用 elems 的下标直接索引 rpcElems：
	// 跳过 nil 之后两个下标的起点就错开了，结果会整体前移，
	// 于是 A 的余额被写进 B 的元素里 —— 不报错，只是账目全错。
	rpcElems := make([]*rpc.BatchElem, 0, len(elems))
	rpcIdx := make([]int, 0, len(elems))
	for i, e := range elems {
		if e == nil {
			continue
		}
		rpcElems = append(rpcElems, &rpc.BatchElem{
			Method: e.Method,
			Params: e.Params,
		})
		rpcIdx = append(rpcIdx, i)
	}

	// 全是 nil 元素时没有请求可发，直接成功。
	// （不这么写的话 rpc 层空批次返回 nil，下面的搬运循环也不会执行，
	// 但显式返回能让意图更好读。）
	if len(rpcElems) == 0 {
		return nil
	}

	err := a.client.BatchCallContext(ctx, rpcElems)

	// 逐个搬回结果：这里必须一一对应，漏一个就等于把失败当成功。
	for k, r := range rpcElems {
		e := elems[rpcIdx[k]]
		e.Result = r.Result
		e.Err = r.Err
		if err != nil && e.Err == nil {
			// 兜底：整批失败时每个元素都必须带上错误。
			// rpc 层正常情况下已经填过，但 BatchCaller 是接口，
			// 别的实现可能没填 —— 这里不能把"不知道"当成"成功"。
			e.Err = err
		}
	}
	return err
}

// ============================================================
// 批次配置
// ============================================================

// DefaultBatchSize 是默认批次大小。
//
// 100 是权衡值：足够把 RTT 的收益吃满（100 次往返 → 1 次），
// 又足够小到响应体不会撞上限、单元素失败不至于拖垮整批。
const DefaultBatchSize = 100

// MaxBatchSize 是批次大小的硬上限。
//
// 超过这个值直接报错而不是截断：静默截断会让调用方以为
// "全部地址都查过了"，而实际只查了一部分。
const MaxBatchSize = 1000

// ============================================================
// 逐元素错误
// ============================================================

// AddressFailure 描述单个地址的查询失败。
type AddressFailure struct {
	// Address 是失败的地址。
	Address chain.Address
	// Err 是失败原因（已翻译成领域分型）。
	Err error
}

// Error 实现 error。
func (f *AddressFailure) Error() string {
	return fmt.Sprintf("%s: %v", f.Address, f.Err)
}

// Unwrap 暴露底层错误，让 errors.Is / errors.As 能继续匹配。
func (f *AddressFailure) Unwrap() error { return f.Err }

// BalanceError 汇总一批余额查询里的【元素级】失败。
//
// 它不是"整个批次挂了"，而是"批次里这几个地址没查到"。
// 用法：
//
//	balances, err := reader.BalancesAt(ctx, addrs, block)
//	var be *BalanceError
//	if errors.As(err, &be) {
//	    for _, f := range be.Failures { ... }  // 精确到地址
//	}
//
// balances 里仍然含有【成功】的那些地址的余额 —— 部分成功不是全失败。
type BalanceError struct {
	// Failures 列出每个失败的地址。
	Failures []AddressFailure
}

// Error 实现 error。
func (e *BalanceError) Error() string {
	if e == nil || len(e.Failures) == 0 {
		return "eth: balance query failed"
	}
	parts := make([]string, 0, len(e.Failures))
	for _, f := range e.Failures {
		parts = append(parts, f.Error())
	}
	return fmt.Sprintf("eth: %d balance queries failed: %s",
		len(e.Failures), strings.Join(parts, ", "))
}

// Unwrap 返回第一个失败的底层错误，方便 errors.Is 判定分型。
func (e *BalanceError) Unwrap() error {
	if e == nil || len(e.Failures) == 0 {
		return nil
	}
	return e.Failures[0].Err
}

// FailedAddresses 返回失败地址列表（便于上层重试或上报）。
func (e *BalanceError) FailedAddresses() []chain.Address {
	if e == nil {
		return nil
	}
	out := make([]chain.Address, 0, len(e.Failures))
	for _, f := range e.Failures {
		out = append(out, f.Address)
	}
	return out
}

// ============================================================
// 批量读取
// ============================================================

// BalancesAt 批量读取多个地址在【指定块高】上的余额。
//
// 与 Snapshot.BalancesAt（顺序调用）的区别：
//
//   - Snapshot.BalancesAt：逐个调，只依赖单次调用能力，延迟随地址数线性增长。
//   - 本方法：合并成批次请求，N 个地址只需 ceil(N/batchSize) 次往返。
//
// block 必须显式给出，本包没有"最新余额"这个概念。
//
// 返回值语义：
//
//   - err == nil：全部地址都查到了。
//   - err 是 *BalanceError：**部分**地址失败了。balances 里仍然有
//     成功那部分的结果，失败明细见 BalanceError.Failures。
//   - err 是其它错误：整批都没成功（例如节点挂了）。
//
// 坑：不能因为 err != nil 就丢弃 balances —— 100 个地址里 1 个失败
// 就丢掉 99 个正确结果，是把"定位问题"变成"重跑一切"。
func (r *Reader) BalancesAt(ctx context.Context, addrs []chain.Address, block uint64) (map[chain.Address]*big.Int, error) {
	out := make(map[chain.Address]*big.Int, len(addrs))
	if len(addrs) == 0 {
		return out, nil
	}
	if r == nil || r.batch == nil {
		return nil, errors.New("eth: reader has no batch caller")
	}

	// 地址去重：重复地址重复查是纯浪费。
	uniq := make([]chain.Address, 0, len(addrs))
	seen := make(map[chain.Address]bool, len(addrs))
	for _, a := range addrs {
		if seen[a] {
			continue
		}
		seen[a] = true
		uniq = append(uniq, a)
	}

	size := r.batchSize()

	var failures []AddressFailure
	for start := 0; start < len(uniq); start += size {
		end := start + size
		if end > len(uniq) {
			end = len(uniq)
		}
		chunk := uniq[start:end]

		bals, chunkFailures, attempted, err := r.balanceChunk(ctx, chunk, block)
		failures = append(failures, chunkFailures...)
		if err != nil {
			// 整批失败：这一批【实际发出去的】地址全部标记为失败。
			// （rpc 层已按 MaxRetries 重试过整批，这里不再重试。）
			//
			// 注意只标记 attempted 而不是整个 chunk：非法地址在
			// balanceChunk 里已经被单独记过一次失败，再记一遍就是
			// 同一个地址报两次错。
			for _, a := range attempted {
				failures = append(failures, AddressFailure{Address: a, Err: err})
			}
			continue
		}
		for a, b := range bals {
			out[a] = b
		}
	}

	if len(failures) > 0 {
		sortFailures(failures)
		return out, &BalanceError{Failures: failures}
	}
	return out, nil
}

// balanceChunk 对一个批次内的地址做一次批量余额查询。
//
// 返回：成功的余额、元素级失败明细、实际发出去的地址、整批级错误。
//
// attempted 是"真的进了 RPC 批次"的地址（不含本地判定的非法地址），
// 用来在整批失败时精确标记失败范围，不重复计数。
func (r *Reader) balanceChunk(ctx context.Context, chunk []chain.Address, block uint64) (map[chain.Address]*big.Int, []AddressFailure, []chain.Address, error) {
	blockTag := encodeBlock(block)

	elems := make([]*BatchElem, 0, len(chunk))
	addrOf := make([]chain.Address, 0, len(chunk))
	var failures []AddressFailure

	for _, a := range chunk {
		norm, err := normalizeAddress(a)
		if err != nil {
			// 地址非法：这是本地就能判定的失败，不该占用一个 RPC 元素。
			// 但必须报出来，否则调用方以为"这个地址余额是 0"。
			failures = append(failures, AddressFailure{Address: a, Err: err})
			continue
		}
		elems = append(elems, &BatchElem{
			Method: "eth_getBalance",
			Params: []any{norm, blockTag},
		})
		addrOf = append(addrOf, a)
	}

	if len(elems) == 0 {
		return nil, failures, nil, nil
	}

	// 整批调用。重试粒度 = 批次（由 rpc 层实现）。
	if err := r.batch.BatchCallContext(ctx, elems); err != nil {
		// 整批失败（传输层/节点故障）。rpc 层已把同一个错误填进每个
		// 元素的 Err，这里只上报整批错误，不重复收集元素级失败。
		return nil, failures, addrOf, err
	}

	bals := make(map[chain.Address]*big.Int, len(elems))
	for i, e := range elems {
		addr := addrOf[i]
		if e.Err != nil {
			// 元素级失败：精确记录是哪个地址、什么原因。
			failures = append(failures, AddressFailure{Address: addr, Err: e.Err})
			continue
		}
		var v hexutil.Big
		if err := json.Unmarshal(e.Result, &v); err != nil {
			failures = append(failures, AddressFailure{
				Address: addr,
				Err:     apperr.Wrap(err, "eth: decode balance"),
			})
			continue
		}
		bal := v.ToInt()
		if bal == nil {
			bal = new(big.Int)
		}
		bals[addr] = bal
	}
	return bals, failures, addrOf, nil
}

// sortFailures 让失败信息按地址排序，输出稳定，便于测试断言与日志比对。
func sortFailures(f []AddressFailure) {
	sort.Slice(f, func(i, j int) bool {
		return f[i].Address.String() < f[j].Address.String()
	})
}

// ============================================================
// 批次大小
// ============================================================

// batchSize 读取当前批次大小（并发安全）。
func (r *Reader) batchSize() int {
	if r == nil {
		return DefaultBatchSize
	}
	n := r.batchSizeVal.Load()
	if n <= 0 {
		return DefaultBatchSize
	}
	return int(n)
}

// SetBatchSize 设置批次大小。
//
// <= 0 视为未设置（用默认值 DefaultBatchSize）。
// 超过 MaxBatchSize 会被拒绝（返回错误），而不是截断 ——
// 静默截断会让调用方误以为所有地址都查过了。
//
// 并发安全：可以在运行期调整。
func (r *Reader) SetBatchSize(n int) error {
	if r == nil {
		return errors.New("eth: nil reader")
	}
	if n < 0 {
		return fmt.Errorf("eth: batch size must be >= 0, got %d", n)
	}
	if n > MaxBatchSize {
		return fmt.Errorf("eth: batch size %d exceeds max %d", n, MaxBatchSize)
	}
	r.batchSizeVal.Store(int64(n))
	return nil
}

// BatchSize 返回当前批次大小。
//
// 返回的是【生效值】：未设置过时返回 DefaultBatchSize。
func (r *Reader) BatchSize() int {
	return r.batchSize()
}
