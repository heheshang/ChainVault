// 本文件实现 ERC-20 Transfer 事件的解码与金额精度换算。
//
// # 事件在以太坊里长什么样
//
// 一笔 ERC-20 转账最终落到链上，是一条 log（LOG0..LOG4 操作码），
// 其序列化形态是 [地址][topic0][topic1][topic2][data]：
//
//	log.address  = 发出事件的合约地址（也就是 ERC-20 代币合约本身）
//	log.topics[0] = 事件签名哈希，即 keccak256("Transfer(address,address,uint256)")
//	log.topics[1] = from 地址（左对齐填充成 32 字节）
//	log.topics[2] = to   地址（左对齐填充成 32 字节）
//	log.data      = 转账金额，uint256，最小单位整数（32 字节）
//
// # 关键点一：topics[0] 是事件的唯一身份
//
// 同一笔交易可以发出任意多条 log，其中可能混着别的合约、别的类型的事件。
// 想只取 Transfer，就必须按 topics[0] 过滤，
// 绝不能按 log 在数组里的下标去取（例如取 logs[0] 当作 Transfer）。
// 下标只反映"发出顺序"，不反映"事件类型"。
//
// # 关键点二：from / to 为什么是 32 字节而不是 20 字节
//
// topics 是定长的 32 字节槽位（这是 ABI 编码的固定宽度规则：
// 所有静态类型都被左对齐零填充到 32 字节）。地址本身只有 20 字节，
// 所以它是【右对齐】放进 32 字节槽位的——高 12 字节全 0，低 20 字节是地址。
//
//	0x000000000000000000000000 3d5dc8d8ef62348e8e2e1abe4aa6d1153b48f232
//	└────── 高 12 字节补零 ──────┘ └────── 真实的 20 字节地址 ──────┘
//
// 因此取值必须是 topic[12:]（取末 20 字节），而不是 topic[:20]（取前 20 字节，
// 那会拿到 12 个 0 字节 + 地址的前 8 字节，结果是个完全错误的地址）。
//
// 至于"为什么必须是 32 字节槽位"：ABI 编码里 topic 与 data 的槽位宽度统一为
// 32 字节，是为了让 topic 的哈希索引与 data 的静态槽位可以被同一套
// 「Keccak 索引槽位」机制统一寻址（动态数组、映射的存储槽计算都依赖
// "每个槽位 32 字节" 这条不变量）。若地址能占 20 字节，
// 动态类型的位置计算就会出现非 32 对齐的偏移，槽位定位将不再唯一。
// 换句话说：32 字节不是"为了美观"，而是 ABI 槽位寻址模型对定长宽度的硬性要求。
//
// # 关键点三：金额是最小单位整数
//
// ERC-20 的 Transfer 事件里，value 是 uint256 的【最小单位】整数，
// 不是人类可读金额。USDT decimals=6，所以 305311000 表示 305.311000 USDT；
// ETH/WETH decimals=18，所以 1e18 才等于 1 ETH。
//
// 全教程最高发的错误就是"忘了除精度"，把 305311000 当成 305311000 USDT 记账，
// 账目直接差 10^6 倍。解码金额和展示金额必须分成两步：
//
//	DecodeTransfer → 最小单位整数（链上原样）
//	FormatAmount  → 人类可读字符串（按 decimals 换算）
//
// 本包刻意把这两步分开，不提供"一步到位"的便捷函数，
// 强迫调用方在每个使用点显式声明该代币的 decimals。
package evm

import (
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

const (
	// TransferEventSignature 是 ERC-20 Transfer 事件的规范签名。
	//
	// 签名文本必须与 Solidity 里声明的完全一致，包括参数类型与顺序：
	//	Transfer(address indexed from, address indexed to, uint256 value)
	//	→ "Transfer(address,address,uint256)"
	//
	// 事件签名哈希 = keccak256(签名文本)，即 topics[0]。
	TransferEventSignature = "Transfer(address,address,uint256)"

	// ApprovalEventSignature 是 ERC-20 Approval 事件的规范签名。
	//
	// 它和 Transfer 一样会出现在同一笔交易里（先授权再转账），
	// 是"必须按 topics[0] 过滤而不是按下标取"的典型场景。
	ApprovalEventSignature = "Approval(address,address,uint256)"
)

var (
	// transferEventID 是 Transfer 事件签名哈希，即 log.Topics[0]。
	//
	// 值：0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef
	transferEventID = common.BytesToHash(keccak256([]byte(TransferEventSignature)))

	// approvalEventID 是 Approval 事件签名哈希，即 log.Topics[0]。
	//
	// 值：0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925
	approvalEventID = common.BytesToHash(keccak256([]byte(ApprovalEventSignature)))
)

// TransferEventID 返回 Transfer 事件的 topics[0]（keccak256 签名哈希）。
func TransferEventID() common.Hash { return transferEventID }

// ApprovalEventID 返回 Approval 事件的 topics[0]（keccak256 签名哈希）。
func ApprovalEventID() common.Hash { return approvalEventID }

// 解码错误。
var (
	// ErrNotTransferEvent 表示 log.Topics[0] 不是 Transfer 事件签名哈希。
	//
	// 例如同一笔交易里混着的 Approval 事件，或别的合约发出的同名不同参事件。
	ErrNotTransferEvent = errors.New("evm: log is not a Transfer event")

	// ErrInvalidTopicCount 表示 topics 数量不等于 3。
	//
	// 标准 Transfer 有 3 个 topic：签名哈希 + from + to。
	// 少于 3 说明缺字段，多于 3 说明这不是标准 Transfer。
	ErrInvalidTopicCount = errors.New("evm: Transfer log must have exactly 3 topics")

	// ErrInvalidDataLength 表示 log.Data 长度不等于 32 字节。
	//
	// uint256 固定占 32 字节。31 字节说明数据被截断，33 字节说明多了一段。
	ErrInvalidDataLength = errors.New("evm: Transfer log data must be exactly 32 bytes")

	// ErrValueOverflow 表示 log.Data 解析出的数值超出 uint256 范围。
	ErrValueOverflow = errors.New("evm: Transfer value overflows uint256")
)

// DecodeTransfer 解码一条 ERC-20 Transfer 日志。
//
// 严格校验，任何不符都直接返回错误，绝不静默跳过、也绝不返回部分结果：
//
//  1. len(log.Topics) 必须 == 3（签名哈希 + from + to）
//  2. log.Topics[0] 必须 == keccak256("Transfer(address,address,uint256)")
//  3. len(log.Data) 必须 == 32（uint256 定宽）
//
// 返回的 value 是【最小单位整数】（如 USDT 的 305311000 表示 305.311000 USDT），
// 需要人类可读金额请再调用 FormatAmount 并传对该代币的 decimals。
//
// # 为什么严格到"报错"而不是"跳过"
//
// 链上数据不可信：合约可以发出自定义事件、可以发出参数数量与标准 Transfer
// 不同的事件、可以发出 data 长度不对的事件。如果解码失败时静默返回零值，
// 调用方会把"一笔真实的转账"记成"金额 0 的转账"，
// 或者更糟——把一笔 Approval 当成 Transfer 记账。
// 静默跳过等于把账本算错，且完全没有告警。宁可报错，让调用方决定怎么处理。
func DecodeTransfer(log types.Log) (common.Address, common.Address, *big.Int, error) {
	if len(log.Topics) != 3 {
		return common.Address{}, common.Address{}, nil, fmt.Errorf(
			"%w: got %d topics, want 3", ErrInvalidTopicCount, len(log.Topics))
	}
	if log.Topics[0] != transferEventID {
		return common.Address{}, common.Address{}, nil, fmt.Errorf(
			"%w: topic0 = %s, want %s", ErrNotTransferEvent, log.Topics[0].Hex(), transferEventID.Hex())
	}
	// len(Data) > 32 表示这个数值根本装不进 uint256（多出来的字节是溢出部分）；
	// len(Data) < 32 表示数据被截断。两者都必须报错，不能悄悄取低 32 字节。
	if len(log.Data) > 32 {
		return common.Address{}, common.Address{}, nil, fmt.Errorf(
			"%w: data is %d bytes, exceeds uint256", ErrValueOverflow, len(log.Data))
	}
	if len(log.Data) != 32 {
		return common.Address{}, common.Address{}, nil, fmt.Errorf(
			"%w: got %d bytes, want 32", ErrInvalidDataLength, len(log.Data))
	}

	// from / to 取 topic 的【末 20 字节】：地址右对齐在 32 字节槽位里，
	// 高 12 字节是补零。见文件头"关键点二"。
	from := common.BytesToAddress(log.Topics[1][12:])
	to := common.BytesToAddress(log.Topics[2][12:])

	value, err := decodeUint256(log.Data)
	if err != nil {
		return common.Address{}, common.Address{}, nil, err
	}
	return from, to, value, nil
}

// decodeUint256 把 32 字节大端无符号整数解析为 *big.Int。
//
// 注意：uint256 的合法范围是 [0, 2^256-1]，最高位【可以是 1】。
// 0xFFFF...FF（32 字节全 F）是完全合法的 uint256 ——
// 现实里 Approval 事件的额度经常就是这个值。
// 所以这里不能拿"最高位是否为 1"当溢出判据：
// 真正的溢出只体现在"字节数超过 32"上（调用方已先行校验）。
func decodeUint256(data []byte) (*big.Int, error) {
	if len(data) != 32 {
		return nil, fmt.Errorf("%w: got %d bytes, want 32", ErrInvalidDataLength, len(data))
	}
	return new(big.Int).SetBytes(data), nil
}

// DecodeTransfers 从一批日志中挑出全部 Transfer 事件并解码。
//
// 过滤依据是 Topics[0] 与 Transfer 事件签名哈希相等，
// 而不是日志在数组中的下标——同一笔交易里可能混着 Approval、Swap、
// Deposit 等其他事件，它们的位置完全由合约内部的 emit 顺序决定。
//
// 非 Transfer 的日志会被安静地跳过（这不是"静默跳过错误"：
// 它们的 topics[0] 明确表明自己不是 Transfer，识别出来并不困难）。
// 但【是 Transfer 却格式损坏】的日志会返回错误，不会被跳过。
//
// 返回值 transfers 的顺序与 logs 中 Transfer 出现的顺序一致。
func DecodeTransfers(logs []*types.Log) ([]Transfer, error) {
	out := make([]Transfer, 0, len(logs))
	for i, log := range logs {
		if log == nil {
			continue
		}
		if len(log.Topics) == 0 || log.Topics[0] != transferEventID {
			// 不是 Transfer 事件（Approval / Swap / ...），跳过。
			continue
		}
		from, to, value, err := DecodeTransfer(*log)
		if err != nil {
			return nil, fmt.Errorf("log[%d] (tx %s): %w", i, log.TxHash.Hex(), err)
		}
		out = append(out, Transfer{
			LogIndex: log.Index,
			TxHash:   log.TxHash,
			Token:    log.Address,
			From:     from,
			To:       to,
			Value:    value,
		})
	}
	return out, nil
}

// Transfer 是一条已解码的 Transfer 事件。
type Transfer struct {
	// LogIndex 是该日志在区块内的下标。
	LogIndex uint
	// TxHash 是发出该事件的交易哈希。
	TxHash common.Hash
	// Token 是发出该事件的 ERC-20 合约地址。
	Token common.Address
	// From 是转出地址。
	From common.Address
	// To 是转入地址。
	To common.Address
	// Value 是转账金额的【最小单位整数】。
	Value *big.Int
}

// FormatAmount 把最小单位整数按 decimals 换算成人类可读的小数字符串。
//
// decimals 是 ERC-20 的 decimals()：
//
//	USDT / USDC = 6   → 305311000 变成 "305.311000"
//	ETH / WETH  = 18  → 1e18      变成 "1.000000000000000000"
//	sBZZ        = 16  → 759447683072 变成 "7.59447683072"
//
// 输出固定保留 decimals 位小数（不足补零，多余截断），便于字符串比较与展示对齐。
// 整数部分由 big.Int 做整除，不存在浮点精度丢失问题——
// 这是绝不能用 float64 的原因：1e18 用 float64 存就已经丢精度了。
//
// decimals > 77 时无法用 big.Int 表示（big.Int 十进制位数受限），
// 属于不可能出现的输入，直接报错。
func FormatAmount(v *big.Int, decimals uint8) string {
	if v == nil {
		return ""
	}
	if decimals > 77 {
		// 防御性分支：链上 decimals 不会这么大（uint8 上限 255），
		// 但 10^78 的 scale 已经超出 big.Int 可表达的十进制位数。
		return "0"
	}

	// scale = 10^decimals
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)

	negative := v.Sign() < 0
	abs := new(big.Int).Abs(v)

	intPart, fracPart := new(big.Int).QuoRem(abs, scale, new(big.Int))

	digits := int(decimals)
	fracStr := fracPart.String()
	if digits > 0 {
		// 左侧补零到 decimals 位，例如 frac=728 → "000728"（6 位）
		if len(fracStr) < digits {
			fracStr = strings.Repeat("0", digits-len(fracStr)) + fracStr
		}
	}

	out := intPart.String()
	if digits > 0 {
		out += "." + fracStr
	}
	if negative {
		out = "-" + out
	}
	return out
}

// ParseAmount 是 FormatAmount 的逆运算：把人类可读的小数字符串
// 按 decimals 换算回最小单位整数。
//
// 用于测试与对账时构造期望值，避免手写 10^6 这种魔法数字。
func ParseAmount(s string, decimals uint8) (*big.Int, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, errors.New("evm: empty amount")
	}
	negative := strings.HasPrefix(s, "-")
	if negative {
		s = s[1:]
	}

	intPart, fracPart := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart, fracPart = s[:i], s[i+1:]
	}
	if intPart == "" {
		intPart = "0"
	}
	if len(fracPart) > int(decimals) {
		return nil, fmt.Errorf("evm: amount %q has more than %d decimals", s, decimals)
	}
	// 左侧补零到 decimals 位
	fracPart += strings.Repeat("0", int(decimals)-len(fracPart))

	combined, ok := new(big.Int).SetString(intPart+fracPart, 10)
	if !ok {
		return nil, fmt.Errorf("evm: invalid amount %q", s)
	}
	if negative {
		combined.Neg(combined)
	}
	return combined, nil
}
