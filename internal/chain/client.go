// Package chain 是 ChainVault 的「链访问用例层」。
//
// # 这个包站在哪一层
//
// 包内只有两样东西：
//
//  1. 业务语义的领域类型（Address / Transfer / TransferQuery）。
//  2. 一个由【用例】拥有的窄接口 Client —— 它描述的是
//     「我要从链上得到什么」，而不是「协议提供了什么」。
//
// 真正的节点访问实现不在这个包里，它在 internal/chain/eth（T3.2 起）。
// 那边的实现包 import 这个包（实现满足接口），
// 而这个包【不 import 任何链 SDK】（除非是纯类型转换所需的最小依赖）。
//
// # 为什么接口定义在用例层，而不是实现旁边
//
// 「接口属于使用方」是 Go 社区的惯例（Effective Go「Interface{}」章），
// 但真正值得讲清楚的是它在这个项目里解决了什么：
//
//  1. **防止接口被实现撑大。** 实现方（go-ethereum 封装）手里有一百个
//     JSON-RPC 方法，如果接口跟着实现走，接口就会变成 go-ethereum 的镜像。
//     接口放在用例层，谁用、谁说了算，用例只声明「我需要这 4 件事」。
//
//  2. **换节点厂商时，边界不移动。** 换供应商只影响 internal/chain/eth 内部，
//     用例层一行不改。抽象的稳定性来自「谁来定义它」，而不是「它现在有几种实现」。
//
//  3. **依赖方向单一。** 用例 → 接口 ← 实现。实现可以换、可以加，
//     但用例层永远不依赖任何具体实现，因此可测（注入 fake）、
//     可替换（换厂商）、可扩展（加第二条链时新写一个实现即可）。
//
// # 4 个方法，只放业务真正要用的
//
//	Head              ≈ eth_blockNumber      （最新高度，用于固定快照）
//	Balance           ≈ eth_getBalance       （某地址在某块高上的余额）
//	Transfers         ≈ eth_getLogs + 解码   （区间内符合条件��转账）
//	SubscribeTransfers≈ eth_subscribe        （区间内符合条件的转账流）
//
// 方法名一律用【业务动词】。文档 11.2 明确要求这一点：
// 若把方法名写成 eth_getLogs / eth_getBalance，调用方读起来像在拼协议报文，
// 业务语义被协议细节淹没；而 SubscribeTransfers 读起来就是「订阅转账」，
// 与底层是不是以太坊、是 JSON-RPC 还是 WebSocket 无关。
//
// 同样地，接口签名里不出现 types.Log / common.Address / common.Hash 这类
// 以太坊专有类型 —— 一旦出现，就等于把以太坊焊死在业务层（蓝图 T8.1 的坑）。
//
// # 显式区块号，不许 nil
//
// Balance 与 Transfers 的区块参数一律显式给出，没有「nil = 最新」的语义。
// 理由见教程 7.2：链在两次查询之间会前进，
// 「查 A 的最新余额」和「查 B 的最新余额」可能落在不同区块，
// 拼出来的快照在时间点上是裂开的。需要「最新」就先取 Head，
// 再把那个具体块高传下去。
package chain

import (
	"context"
	"math/big"
	"strings"
)

// ============================================================
// 领域类型（业务语义，不含任何链 SDK 类型）
// ============================================================

// Address 是链上账户地址。
//
// 用规范化后的字符串表示（"0x" 前缀 + 小写十六进制）。
// 之所以不用 20 字节数组：地址在本项目里总是要落库、要进配置、
// 要给人看，字符串形态直接可用，而数组形态在每个使用点都要转 hex。
//
// 规范化（NormalizeAddress）保证同一个地址只有一种写法，
// 避免 "0xAbC" 与 "0xabc" 被当成两个账户。
type Address string

// NormalizeAddress 规范化地址字符串：去空白、统一小写、补 "0x" 前缀。
//
// 规范化后仍不是合法地址的字符串不会被拒绝 —— 校验地址格式是
// 入口层（配置/用户输入）的责任，本层假定地址已经被校验过，
// 只保证「同一个地址只有一种写法」。
func NormalizeAddress(s string) Address {
	s = strings.TrimSpace(s)
	s = strings.ToLower(s)
	if s != "" && !strings.HasPrefix(s, "0x") {
		s = "0x" + s
	}
	return Address(s)
}

// Normalized 返回自身规范化后的形式。
func (a Address) Normalized() Address { return NormalizeAddress(string(a)) }

// IsZero 判断是否为空地址（"0x0000...0000" 或空串）。
func (a Address) IsZero() bool {
	n := string(a.Normalized())
	return n == "" || n == "0x"+strings.Repeat("0", 40)
}

// String 返回规范化后的地址串。
func (a Address) String() string { return string(a.Normalized()) }

// Hash 是交易哈希或区块哈希（规范化后的十六进制字符串）。
type Hash string

// Normalized 返回自身规范化后的形式。
func (h Hash) Normalized() Hash { return Hash(strings.ToLower(strings.TrimSpace(string(h)))) }

// Transfer 是一条业务层的转账记录。
//
// 注意：这里是「转账」，不是「日志」。
// 原始链上日志可能混着 Approval / Swap / Deposit 等事件，
// 而业务只关心「谁转给谁、转了多少、什么时候」。
// 把协议层的日志翻译成这个类型，是链访问实现层的责任。
type Transfer struct {
	// Token 是代币合约地址（原生币转账时为空）。
	Token Address
	// From 是转出地址。
	From Address
	// To 是转入地址。
	To Address
	// Amount 是转账金额的【最小单位整数】（未做 decimals 换算）。
	//
	// 为什么保留最小单位整数：decimals 是代币自身的属性，
	// 而接口层不应该假设调用方知道每个代币的精度。
	// 需要人类可读金额请调用方按 decimals 换算
	// （internal/evm.FormatAmount）。
	Amount *big.Int
	// TxHash 是发出这笔转账的交易哈希。
	TxHash Hash
	// Block 是包含这笔转账的区块高度。
	Block uint64
	// LogIndex 是该日志在区块内的下标。
	//
	// 与 TxHash 一起构成【唯一键】(tx_hash, log_index)：
	// 一笔交易可以发出多条 Transfer 日志（批量转账、合约内部循环），
	// 只按 tx_hash 去重会把它们压成一条，金额直接少算。
	LogIndex uint32
}

// TransferQuery 是一次转账查询（拉取或订阅）的筛选条件。
//
// 全部字段都是「零值即不过滤」，除了区块范围：
// FromBlock / ToBlock 显式给出，避免"最新"带来的时间点裂缝。
type TransferQuery struct {
	// Tokens 限定代币合约；为空表示不限定。
	Tokens []Address
	// Recipients 限定转入地址；为空表示不限定。
	Recipients []Address
	// Senders 限定转出地址；为空表示不限定。
	Senders []Address
	// FromBlock 是起始区块高度（含）。
	FromBlock uint64
	// ToBlock 是结束区块高度（含）。
	//
	// 0 表示「由调用方显式指定」——在本接口里，ToBlock 必须大于 0，
	// 调用方应先用 Head 拿到最新高度再填。
	// 实现层若收到 ToBlock == 0，应当直接返回错误，而不是默默当成"最新"。
	ToBlock uint64
	// MinAmount 是最小金额门槛；nil 表示不限定。
	MinAmount *big.Int
}

// ============================================================
// 用例层接口
// ============================================================

// Client 是用例层对链访问的窄接口。
//
// 只包含业务真正用到的 4 个方法。刻意【不】包含：
//
//   - CodeAt / PendingNonceAt / TransactionByHash：当前用例用不到，
//     加进来就是"为了以后方便"，而接口一旦变宽就要维护它。
//   - SendRawTransaction：写链与读链的失败语义完全不同
//     （写链要防双发、要管 nonce），混在一个接口里会让上层
//     分不清"重试安全"这件事。
//
// 实现方在 internal/chain/eth；用例层通过这个接口访问链。
type Client interface {
	// Head 返回当前链的最新区块高度。
	//
	// 用途是「固定快照」：先拿一次 Head，再把它当作具体块高传给
	// Balance / Transfers，保证一组查询落在同一个时间点。
	Head(ctx context.Context) (uint64, error)

	// Balance 返回某地址在指定区块高度上的余额（最小单位整数）。
	//
	// block 必须显式给出。实现层禁止把 0 或 nil 解释为"最新"。
	Balance(ctx context.Context, addr Address, block uint64) (*big.Int, error)

	// Transfers 返回指定区块区间内、符合筛选条件的转账。
	//
	// FromBlock / ToBlock 必须显式给出且 FromBlock <= ToBlock。
	// 返回空切片表示区间内没有匹配项，不是错误。
	Transfers(ctx context.Context, q TransferQuery) ([]Transfer, error)

	// SubscribeTransfers 订阅满足筛选条件的转账流。
	//
	// 返回的 channel 由实现方负责关闭；调用方通过 ctx 取消订阅。
	// 实现方在 ctx 结束后必须让 goroutine 退出并关闭 channel。
	SubscribeTransfers(ctx context.Context, q TransferQuery) (<-chan Transfer, error)
}
