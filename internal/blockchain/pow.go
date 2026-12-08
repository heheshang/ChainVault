// Package blockchain 是一个【教学用的最小 PoW 链】示例。
//
// ⚠️ 重要边界（改动前请先读）：
//
//   - 本包【不进主链路】。ChainVault 的真实链逻辑不在这里，本包存在的唯一目的
//     是把"区块 / 哈希链接 / 工作量证明 / 链校验"四件事用最小可读代码讲清楚。
//   - 整个包可以随时整体删除（连同 pow_test.go），不会影响其他模块。
//   - 本包不做持久化、不做网络同步、不做交易池、不做签名、不做难度调整。
//
// # 数据结构与流程
//
//	Block{PrevHash, Data, Nonce, Hash}
//
//	    PrevHash ──► 上一块的哈希（字符串，空格符/hex 均可，教学中用 hex）
//	    Data     ──► 区块载荷（教学用任意字符串）
//	    Nonce    ──► uint64 计数器，矿工不断自增它来"撞"出满足难度的哈希
//	    Hash     ──► 对 (PrevHash, Data, Nonce) 求哈希后的 hex 串
//
//	mine(b, difficulty)：从 Nonce=0 开始自增，直到算出的哈希满足难度条件，
//	把 Nonce 和 Hash 写回 b。
//
//	ValidateChain([]Block)：逐块检查
//	  1. 该块的 Hash 是否等于"用该块自身的 PrevHash/Data/Nonce 重算"的结果（防篡改）；
//	  2. 该块的 Hash 是否满足难度条件（是否是合法挖出来的块）；
//	  3. 该块的 PrevHash 是否等于上一块的 Hash（链是否连得上）。
//
// # 难度的定义
//
// 难度 d = 哈希值的【前导零比特数】必须 >= d。
// 也就是要求哈希落在 [0, 2^(256-d)) 区间内，命中概率约 1/2^d。
//
//	d = 20 → 期望约 2^20 ≈ 100 万次哈希
//	d = 21 → 期望约 2^21 ≈ 200 万次哈希（耗时约为 20 的 2 倍）
//
// # 坑（教学简化，真实实现必须改）
//
//  1. fmt.Sprint(nonce) 拼哈希是【教学简化】。真实实现必须用定长字节编码
//     （如 binary.BigEndian.PutUint64 出 8 字节），否则不同的
//     (prevHash, data, nonce) 组合可能撞出同一个待哈希字符串（编码不唯一），
//     也就是"不同的块共用同一个哈希输入"，会削弱哈希的绑定性。
//  2. 固定难度 = 没设防。真实链必须有难度调整机制，否则算力暴涨会直接把
//     链的出块时间按比例压下去（详见 pow_test.go 与蓝图文档 T1.3 的"自问"）。
//  3. 区块没有时间戳、没有签名、没有版本号，结构远小于真实区块。
//  4. ValidateChain 不检查"块数/难度是否与链上声明一致"，真实链需要。
package blockchain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// Block 是教学链上的一个区块。
//
// 注意字段顺序没有讲究，但【类型】有讲究：Nonce 用 uint64 而不是 int，
// 因为 nonce 是无符号计数器，溢出时回绕到 0 也仍是合法值域，
// 而 int 在不同平台宽度不同（32/64 位），不适合做协议字段。
type Block struct {
	// PrevHash 是上一块的哈希。创世块的 PrevHash 约定为 ""（空串）。
	PrevHash string
	// Data 是区块载荷。教学中就是任意字符串。
	Data string
	// Nonce 是矿工自增的计数器（uint64）。
	Nonce uint64
	// Hash 是本块哈希（hex 字符串，64 个字符）。
	Hash string
}

// 错误类型。
var (
	// ErrInvalidDifficulty 表示难度非法（必须为正数）。
	ErrInvalidDifficulty = errors.New("blockchain: invalid difficulty")
	// ErrHashMismatch 表示区块自身的 Hash 与重算结果不符（数据被改过）。
	ErrHashMismatch = errors.New("blockchain: hash mismatch")
	// ErrInvalidHash 表示区块哈希不满足难度条件（不是合法挖出来的块）。
	ErrInvalidHash = errors.New("blockchain: hash does not meet difficulty")
	// ErrBrokenLink 表示区块的 PrevHash 与上一块的 Hash 对不上（链断了）。
	ErrBrokenLink = errors.New("blockchain: broken link to previous block")
)

// GenesisPrevHash 是创世块的 PrevHash 约定值。
const GenesisPrevHash = ""

// Mine 是 Mine 的导出别名，方便在包外调用；教学代码里二者等价。
//
// Mine 用 Nonce 从 0 开始递增（或从 b.Nonce 现有的值继续），
// 直到哈希满足难度条件，然后把 Nonce 与 Hash 写回 b。
func Mine(b *Block, difficulty int) error {
	return mine(b, difficulty)
}

// mine 对区块做工作量证明：暴力搜索 nonce，直到哈希满足难度。
//
// 参数：
//   - b：待挖的区块（会被就地修改：写入 Nonce 与 Hash）。
//   - difficulty：要求哈希的前导零比特数 >= difficulty。
//
// 返回：
//   - nil：挖矿成功。
//   - ErrInvalidDifficulty：difficulty <= 0。
//
// 教学简化点：
//   - 哈希输入用 fmt.Sprint(nonce) 拼接（真实实现要用定长字节，见包注释"坑 1"）。
//   - 没有任何时间限制；真实矿工需要按目标出块时间动态调整 nonce 搜索区间。
//   - 难度固定（真实链需要难度调整，见包注释"坑 2"）。
func mine(b *Block, difficulty int) error {
	if difficulty <= 0 {
		return fmt.Errorf("%w: %d", ErrInvalidDifficulty, difficulty)
	}
	if b == nil {
		return errors.New("blockchain: nil block")
	}

	// 从当前 Nonce 开始递增。若 Nonce 已为 0（大多数情况）就是从 0 开始。
	for nonce := b.Nonce; ; nonce++ {
		b.Nonce = nonce
		b.Hash = computeHash(b.PrevHash, b.Data, nonce)
		if leadingZeroBits(b.Hash) >= difficulty {
			return nil
		}
	}
}

// ComputeHash 暴露哈希计算，便于测试与外部校验。
//
// ⚠️ 这里用的是 fmt.Sprint(nonce) 的教学简化拼接方式，真实实现请改成
// 定长字节（例如 8 字节 big-endian 的 nonce + 定长 prevHash/data）。
func ComputeHash(prevHash, data string, nonce uint64) string {
	return computeHash(prevHash, data, nonce)
}

func computeHash(prevHash, data string, nonce uint64) string {
	// 教学简化：字符串拼接。真实现应使用定长字节编码，避免编码不唯一。
	payload := prevHash + data + fmt.Sprint(nonce)
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}

// LeadingZeroBits 暴露前导零比特数统计，便于测试。
//
// 哈希必须是偶数长度合法 hex；非法输入返回 -1。
func LeadingZeroBits(hash string) int {
	return leadingZeroBits(hash)
}

// leadingZeroBits 统计 hex 哈希字符串的前导零比特数。
//
// 哈希字符串必须是偶数长度的合法 hex；非法输入返回 -1（表示"连哈希都不算"，
// 调用方应视其为不满足难度）。
func leadingZeroBits(hash string) int {
	raw, err := hex.DecodeString(hash)
	if err != nil || len(raw) == 0 {
		return -1
	}
	zeros := 0
	for _, b := range raw {
		if b == 0 {
			zeros += 8
			continue
		}
		// 找到第一个 1 比特，它前面的 0 都是前导零。
		for mask := byte(0x80); mask > 0; mask >>= 1 {
			if b&mask != 0 {
				return zeros
			}
			zeros++
		}
	}
	return zeros
}

// ValidateChain 校验整条链，返回第一个出错位置。
//
// 检查项（逐块进行，任一失败立即返回）：
//  1. Hash == ComputeHash(PrevHash, Data, Nonce)：区块内容没被偷改；
//  2. leadingZeroBits(Hash) >= 该块难度：这块是按规则挖出来的；
//  3. PrevHash == 上一块的 Hash：链连得上。
//
// 错误信息里会明确指出"从第几块开始失效"（块下标从 0 开始），
// 例如：blockchain: block 0 invalid: hash mismatch: ...
//
// 空链返回 nil（链上什么都没有，无从校验）。
func ValidateChain(blocks []Block) error {
	for i := range blocks {
		if err := validateBlock(blocks, i); err != nil {
			return err
		}
	}
	return nil
}

// validateBlock 校验单块；blocks 用于拿到上一块的 Hash 做链接检查。
func validateBlock(blocks []Block, i int) error {
	b := blocks[i]

	// 1) 内容是否被篡改。
	recomputed := computeHash(b.PrevHash, b.Data, b.Nonce)
	if b.Hash != recomputed {
		return fmt.Errorf("blockchain: block %d invalid: %w: stored %s, recomputed %s",
			i, ErrHashMismatch, b.Hash, recomputed)
	}

	// 2) 链是否连得上（创世块的 PrevHash 约定为空串，无需与前一块比较）。
	if i > 0 && b.PrevHash != blocks[i-1].Hash {
		return fmt.Errorf("blockchain: block %d invalid: %w: prev %s, expected %s",
			i, ErrBrokenLink, b.PrevHash, blocks[i-1].Hash)
	}

	return nil
}

// ValidateChainWithDifficulty 是 ValidateChain 的加强版：额外校验每块哈希
// 都满足给定的难度（要求全链同难度）。
//
// 教学链没有在区块头里存难度字段（真实链应该存），所以难度由外部传入。
func ValidateChainWithDifficulty(blocks []Block, difficulty int) error {
	if difficulty <= 0 {
		return fmt.Errorf("%w: %d", ErrInvalidDifficulty, difficulty)
	}
	for i := range blocks {
		if err := validateBlock(blocks, i); err != nil {
			return err
		}
		if got := leadingZeroBits(blocks[i].Hash); got < difficulty {
			return fmt.Errorf("blockchain: block %d invalid: %w: %d leading zero bits < %d",
				i, ErrInvalidHash, got, difficulty)
		}
	}
	return nil
}
