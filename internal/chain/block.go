// 本文件补充「区块头」这一业务类型（蓝图 T6.2 起需要）。
//
// # 索引器为什么需要区块头，而不是只要转账
//
// 索引器落库的是 transfers，但 transfers 表有一个指向 blocks 的外键。
// 这不是 DBA 的洁癖，而是三个真实需求的交集：
//
//  1. **时间戳**：转账的时间属于区块，不属于日志。日志里没有时间字段，
//     要落 ts 就必须拿到区块头。
//  2. **重组检测（T6.3）**：判断"这条链还是不是我扫的那条链"，
//     唯一可靠的办法是比 parent_hash。没有区块头就无从判断。
//  3. **可核对性**：出问题时运维要能回答"第 N 块是不是存在、它的父块是谁"，
//     没有区块表就只能再去问节点 —— 而节点可能已经不在那个高度了。
//
// # 为什么 parent_hash 单独成字段而不是自己算
//
// 区块头哈希是整段 RLP 的 keccak，本层不持有完整头（不需要 stateRoot /
// receiptsRoot 那些），算不出来。所以哈希必须来自节点，
// 并且要原样存下来 —— 自己拼一个"看起来像哈希"的值是自欺欺人。
package chain

import "time"

// Block 是业务层视角的区块头。
//
// 只保留索引与重组判定真正用得到的字段。刻意【不】包含 transactions /
// stateRoot / gasLimit 之类：它们在这里没有任何使用者，
// 放进来只会让「一个区块」这个类型的含义变模糊（蓝图 T8.1 的坑）。
type Block struct {
	// Number 是区块高度（创世块为 0）。
	Number uint64
	// Hash 是本区块的哈希。
	Hash Hash
	// ParentHash 是父区块的哈希，重组检测的关键（T6.3）。
	ParentHash Hash
	// Time 是区块的打包时间（落库进 transfers.ts / blocks.ts）。
	Time time.Time
}
