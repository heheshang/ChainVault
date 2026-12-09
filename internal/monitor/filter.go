// Package monitor 提供链上监控的判定逻辑（T4.1）。
//
// # 这个包负责什么
//
// internal/chain/eth 负责「拿到事件」，internal/monitor 负责「判断事件要不要报警」。
// 两者分开的理由是判据是业务语义（阈值、黑白名单、风控规则），
// 而事件获取是协议语义（订阅、重连、解码）。
//
// 混在一起的代价：换一条链（internal/chain/cosmos）时，
// 判据（阈值规则）本不该跟着重写，却被链的 SDK 类型污染了。
//
// # 纯函数优先
//
// 本包的核心判据全部写成【纯函数】：
//
//	IsLargeTransfer(value *big.Int, threshold *big.Int) bool
//
// 纯函数意味着：
//
//   - 没有 I/O、没有时钟、没有全局状态；
//   - 可以直接表驱动测试穷举边界；
//   - 可以在任何 goroutine 里并发调用；
//   - 判错时不用怀疑并发与时序，只可能是算错了。
//
// 这一层是监控系统的地基：告警漏报与误报都源于判据，
// 而判据必须是能被穷举验证的东西。
package monitor

import (
	"errors"
	"math/big"
)

// ============================================================
// 错误
// ============================================================

var (
	// ErrInvalidThreshold 表示阈值非法（负数）。
	//
	// 阈值必须是【非负】的：负阈值会让「金额为 0 的转账」都算大额，
	// 告警立刻被噪声淹没 —— 而这种错误不会有任何报错提示，
	// 只会表现为「告警多得没法看」。
	ErrInvalidThreshold = errors.New("monitor: threshold must be non-negative")

	// ErrInvalidDecimals 表示 decimals 超出 big.Int 可表达的十进制位数上限。
	ErrInvalidDecimals = errors.New("monitor: decimals out of range")
)

// ============================================================
// 阈值判定（纯函数）
// ============================================================

// IsLargeTransfer 判断金额是否达到阈值。
//
// 语义定义（这三条是全部的判定规则，别加第四条）：
//
//  1. 恰好【等于】阈值 → true（"达到阈值"包含等于）。
//     这是最容易搞反的一条：写成 value > threshold 会让
//     "刚好 100000 USDT" 的转账漏报，而漏报在大额监控里是最贵的错误。
//
//  2. threshold 为 nil → true（不设门槛，一律通过）。
//     nil 表示「没有配置阈值」，不是「阈值为 0」。
//     两者必须区分：阈值为 0 意味着「任何金额都算大额」，
//     而 nil 意味着「这条链路不做金额过滤」。
//
//  3. value 为 nil → false（金额未知，不能判定为大额）。
//     nil 意味着「这笔转账的金额没解出来」——在监控场景下，
//     未知金额绝不能当成大额（会误报），也不能当成非大额（会漏报），
//     所以这里返回 false，由调用方按「数据异常」单独告警。
//
// 比较一律用 big.Int.Cmp，不用 float64、不用 uint64：
//
//   - float64 只有 53 位尾数，1e18 用 float64 存就已经丢精度了；
//   - uint64 上限 ~1.8e19，10^18 级别的金额虽然放得下，
//     但 10^6 decimals 换算 + 累加很容易溢出；
//   - big.Int 是链上金额的标准表示，无损。
func IsLargeTransfer(value *big.Int, threshold *big.Int) bool {
	if threshold == nil {
		// 未配置阈值 → 不做金额过滤。
		return true
	}
	if value == nil {
		// 金额未知：不判定为大额。
		return false
	}
	// Cmp >= 0 即 value >= threshold（含相等）。
	return value.Cmp(threshold) >= 0
}

// ValidateThreshold 校验阈值是否可用。
//
// 负阈值必须被拒绝：它会让 IsLargeTransfer 对几乎所有金额返回 true。
func ValidateThreshold(threshold *big.Int) error {
	if threshold == nil {
		return nil
	}
	if threshold.Sign() < 0 {
		return ErrInvalidThreshold
	}
	return nil
}

// ============================================================
// 阈值构造
// ============================================================

// MaxDecimals 是 big.Int 能安全表示的十进制位数上限。
//
// big.Int 的十进制位数受 int 限制，但 10^78 已经是天文数字，
// 链上 uint256 最大约 1.16e77，再往上没有意义。
const MaxDecimals = 77

// ThresholdFromTokens 按代币精度把「人类可读的代币数量」换算成最小单位整数。
//
// 例：USDT decimals=6，100000 个 USDT 对应的最小单位整数是
//
//	100000 * 10^6 = 100000000000
//
// 为什么必须在这里换算而不是在判定处：
//
//   - 链上的 Transfer 事件里 value 永远是【最小单位整数】，
//     比较必须在同一个量纲上进行；
//   - 忘记除精度是整个教程最高发的错误：把 305311000 当成 305311000 USDT，
//     账目差 10^6 倍。在监控场景里这表现为「阈值设了 100000，
//     结果 0.1 个 USDT 的转账就报警了」。
//
// decimals > MaxDecimals 会返回错误而不是静默截断。
func ThresholdFromTokens(amount *big.Int, decimals uint8) (*big.Int, error) {
	if amount == nil {
		return nil, errors.New("monitor: nil token amount")
	}
	if amount.Sign() < 0 {
		return nil, errors.New("monitor: negative token amount")
	}
	if int(decimals) > MaxDecimals {
		return nil, ErrInvalidDecimals
	}

	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)
	return new(big.Int).Mul(amount, scale), nil
}

// ============================================================
// 过滤器
// ============================================================

// Filter 按阈值筛掉不达标的转账。
//
// 它是一个极薄的封装：真正的判定在 IsLargeTransfer 这个纯函数里。
// 保留这个类型是为了让调用点读起来像业务语言
// （「这个过滤器放行了吗」），而不是散落着裸函数调用。
type Filter struct {
	// threshold 是最小单位整数阈值；nil 表示不按金额过滤。
	threshold *big.Int
}

// NewFilter 创建过滤器。threshold 为 nil 表示不过滤金额。
//
// 阈值非法（负数）时返回错误，而不是悄悄把负阈值当成 0。
func NewFilter(threshold *big.Int) (*Filter, error) {
	if err := ValidateThreshold(threshold); err != nil {
		return nil, err
	}
	return &Filter{threshold: threshold}, nil
}

// Threshold 返回过滤器的阈值（副本语义：调用方不应修改它）。
func (f *Filter) Threshold() *big.Int {
	if f == nil || f.threshold == nil {
		return nil
	}
	return new(big.Int).Set(f.threshold)
}

// Accept 判断一笔转账是否通过过滤。
//
// value 是【最小单位整数】（链上原样），不是人类可读金额。
func (f *Filter) Accept(value *big.Int) bool {
	if f == nil {
		return true
	}
	return IsLargeTransfer(value, f.threshold)
}
