// Package monitor 提供链上监控的判定逻辑。
//
// 职责划分：internal/chain/eth 负责「拿到事件」，本包负责「判断事件要不要报警」。
// 判据是业务语义（阈值、黑白名单、风控规则），事件获取是协议语义（订阅、重连、解码）;
// 混在一起的话，换一条链时判据会被链 SDK 的类型污染。
//
// # 纯函数优先
//
// 核心判据（如 IsLargeTransfer）全部是纯函数：无 I/O、无时钟、无全局状态，
// 因此可以表驱动穷举边界、可以在任何 goroutine 里并发调用，
// 判错时也只需要怀疑「算错了」，不需要怀疑并发与时序。
// 告警的漏报与误报都源于判据，而判据必须是能被穷举验证的东西。
package monitor

import (
	"errors"
	"math/big"
)

// ============================================================
// 错误
// ============================================================

var (
	// ErrInvalidThreshold 表示阈值为负。
	//
	// 负阈值会让「金额为 0 的转账」都算大额，告警立刻被噪声淹没，
	// 而且不会有任何报错提示。
	ErrInvalidThreshold = errors.New("monitor: threshold must be non-negative")

	// ErrInvalidDecimals 表示 decimals 超出 big.Int 可表达的十进制位数上限。
	ErrInvalidDecimals = errors.New("monitor: decimals out of range")
)

// ============================================================
// 阈值判定（纯函数）
// ============================================================

// IsLargeTransfer 判断金额是否达到阈值。三条规则，别加第四条：
//
//  1. 恰好等于阈值 → true（「达到」包含等于）。写成 > 会让「刚好 100000 USDT」
//     漏报，而漏报是大额监控里最贵的错误。
//  2. threshold 为 nil → true（不设门槛）。nil 是「没配置阈值」，
//     不是「阈值为 0」。
//  3. value 为 nil → false（金额未知不能判定为大额）。既不能当大额（误报），
//     也不能当非大额（漏报），由调用方按「数据异常」单独处理。
//
// 一律用 big.Int.Cmp：float64 只有 53 位尾数（1e18 就已丢精度），
// uint64 在精度换算和累加时容易溢出。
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

// ThresholdFromTokens 按代币精度把「人类可读数量」换算成最小单位整数。
//
//	USDT(decimals=6): 100000 → 100000 * 10^6 = 100000000000
//
// 必须在构造阈值时换算：链上 Transfer 的 value 永远是最小单位，
// 比较必须在同一量纲上进行。漏掉精度是最高发的错误，
// 表现为「阈值设了 100000，结果 0.1 USDT 就报警」。
//
// decimals > MaxDecimals 返回错误而不是静默截断。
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
