// 本文件是 ChainDriver 抽象（蓝图 T8.1）：业务层看到的链，只有四个业务动词。
//
// # 抽象成立的硬指标
//
// 业务层代码（cmd、monitor、indexer、alert、risk）完全 import 不到
// go-ethereum。这不是靠约定，而是靠本文件【不】持有任何 SDK 类型：
//
//	TransferFilter  → 业务筛选条件（代币、转出方、转入方、最小金额、区块区间）
//	Transfer        → 复用 internal/chain 的业务转账类型
//	Block           → 复用 internal/chain 的业务区块头
//	TxHash          → internal/chain.Hash
//
// 验证方式：grep 业务层目录的 import 块，看不到 go-ethereum 即可。
//
// # 四个方法
//
//	Name / SubscribeTransfers / GetBlock / SendTx / Health
//
// （Name 不是动词，是身份；其余四个是业务真正需要的动作）。
//
// # 试金石
//
// 「新增一条链时，需要改接口本身吗？」
// 需要 → 抽象漏了。
//
// 本接口的签名只用了业务类型，加一条 Cosmos 链只需新写一个实现；
// 若某条链缺少某个能力（比如 Cosmos 的 SendTx 是 Cosmos 交易格式），
// 那是【实现内部】的编码问题，不是接口的第四、第五个方法。
// 能力差异用 Health 的返回描述，而不是把接口拆成一堆可选方法。
//
// # 为什么 SendTx 收 raw []byte 而不是 *types.Transaction
//
// 签名是钱包侧的事（internal/wallet），链驱动只负责「把这串字节送出去」。
// 收 raw 字节，驱动就不需要认识签名器，也不需要知道交易是 legacy 还是 type-2；
// 换链时签名方式变了，驱动不变。
package chain

import (
	"context"
	"math/big"
)

// ChainDriver 是一条链对业务层暴露的全部能力。
//
// 实现必须并发安全：同一条链上可能同时有多个订阅和发送。
type ChainDriver interface {
	// Name 返回链的稳定标识（"ethereum"、"cosmos"），用于日志与指标标签。
	Name() string

	// SubscribeTransfers 订��满足条件的转账，直到 ctx 取消。
	//
	// 返回的 channel 由实现关闭：ctx 取消后必须关闭并让所有 goroutine 退出。
	// 订阅断线由实现内部重连，调用方看不到。
	SubscribeTransfers(ctx context.Context, f TransferFilter) (<-chan Transfer, error)

	// GetBlock 返回指定高度的区块头（显式高度，没有 nil = 最新）。
	GetBlock(ctx context.Context, n uint64) (*Block, error)

	// SendTx 广播一串已签名的交易字节，返回交易哈希。
	//
	// 返回 nil 错误只代表「节点接受进池」，不代表上链。
	SendTx(ctx context.Context, raw []byte) (TxHash, error)

	// Health 检查链连接是否可用（启动自检与 /health 用）。
	Health(ctx context.Context) error
}

// TxHash 是交易哈希（业务层别名，不暴露 SDK 类型）。
type TxHash = Hash

// TransferFilter 是订阅的筛选条件。
//
// 零值字段表示不限制；区块区间必须显式给出（见 chain.Client 的说明）。
type TransferFilter struct {
	// Tokens 限定代币合约。
	Tokens []Address
	// Senders / Recipients 限定转出 / 转入。
	Senders    []Address
	Recipients []Address
	// MinAmount 最小金额（nil = 不限制）。
	MinAmount *big.Int
}
