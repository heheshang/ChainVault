// 本文件实现"消息 → 哈希 → 签名 → 恢复公钥 → 比地址"这条链路。
//
// 整体流程：
//
//	明文消息 ──► Keccak-256 ──► 32 字节哈希 ──► crypto.Sign ──► 65 字节签名 [R||S||V]
//	                                                                   │
//	                                                     crypto.SigToPub（公钥恢复）
//	                                                                   ▼
//	                                        公钥 → Keccak → 末 20 字节 → EIP-55 地址
//	                                                                   │
//	                                                            与派生地址比较
//
// # 为什么是"恢复公钥再比地址"，而不是"拿地址直接验签"
//
// 这不是实现偏好，而是 ECDSA 的结构性事实：签名本身【不携带公钥】。
//
// 签名 (R, S) 是两个曲线上的点，与公钥 Q = d·G 之间的绑定关系来自两条方程：
//
//	R = k·G                      （k 是每次签名随机生成的 nonce）
//	S = k⁻¹(z + R·d) mod N        （z 是消息哈希，d 是私钥）
//
// 验签需要公钥 Q：验证 z·G == R·Q + S·G。而地址只是公钥的哈希（Keccak 的末 20 字节），
// 【无法反推回公钥】—— 哈希是单向的。所以"拿地址直接验签"在密码学上做不到：
//
//	地址 ──Keccak⁻¹──► 公钥？   ← 不存在这个逆运算
//
// 于是有两条路：
//
//  1. 持有公钥时：直接用公钥验签（crypto.VerifySignature），最省事。
//  2. 只有签名、没有公钥时：用签名里附带的恢复码 V 反推出公钥，再由公钥推出地址，
//     最后比较两个地址。V（recovery id）正是为此而存在——它告诉恢复算法
//     "从曲线的 4 个候选点中该选哪一个"。
//
// 以太坊的交易流程走的是第 2 条路：节点只收到签名，sender 地址要从签名里反推，
// 因为协议没有额外携带公钥字段（EIP-1559 的签名预算是按 20 字节地址设计的）。
//
// # 为什么签名里能带出公钥
//
// 给定 (R, S, z) 可以解出 nonce 的候选：
//
//	k = (z + R·d)·S⁻¹ mod N
//
// 看似需要私钥 d，但实际上曲线上的点 R = k·G 有 4 个候选（k、k+n、k+2n、k+3n），
// 而公钥 Q = R·S⁻¹·(z·G) 同样有 4 个候选。恢复码 V 就是这 4 个候选的编号（0..3），
// 遍历 4 个候选、逐个验证签名有效性，就能唯一确定正确的公钥——全程不需要私钥。
//
// 代价：每个签名多出 1 字节，且理论上存在"恢复出错误公钥"的可能，
// 所以用完必须比较地址，而不是默认信任恢复结果。
//
// # 三个必须记住的坑
//
//  1. crypto.Sign 只接受【恰好 32 字节】的哈希。喂原文会 panic
//     （crypto.Sign → secp256k1.Sign 里 C 指针解引用越界；nocgo 版本则返回
//     "hash is required to be exactly 32 bytes"）。所以必须先哈希。
//  2. crypto.Sign 返回的 V 是【0/1】，不是以太坊交易里常见的 27/28。
//     go-ethereum 的 crypto.Sign 内部已经把 compact 签名的 27/28 减掉了 27。
//     本包保留 geth 的原生 0/1 形式，并在注释里明确标注，避免与 27/28 混用。
//  3. crypto.SigToPub 要求签名是【65 字节】的 [R||S||V] 格式。
//     传 64 字节的 [R||S] 会报 "invalid signature"；V 缺省或 >= 4 同样报错。
//
// # 与 go-ethereum 的关系
//
// 本包只做薄封装：哈希用本包自己的 keccak256（语义与 geth 的 Keccak256 一致），
// 签名与恢复交给 geth 的 crypto.Sign / crypto.SigToPub，地址派生复用
// address.go 里的 publicKeyToAddress / toChecksumAddress，保证全链路同构。
package evm

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
)

const (
	// SignatureLength 是 go-ethereum 签名（compact 格式）的字节长度。
	//
	// 结构为 [R(32) || S(32) || V(1)]，共 65 字节。
	// 其中 V 是恢复码（recovery id），取值 0 或 1（见 Sign 的说明）。
	//
	// 注意：crypto.VerifySignature 接受的是【64 字节】的 [R||S]，
	// 不含 V；crypto.SigToPub 接受的才是 65 字节含 V 的版本。
	SignatureLength = 65
)

var (
	// ErrInvalidSignature 表示签名的十六进制长度或内容非法。
	ErrInvalidSignature = errors.New("evm: invalid signature")
	// ErrSignatureRecovery 表示从签名恢复公钥失败。
	ErrSignatureRecovery = errors.New("evm: signature recovery failed")
)

// MessageHash 计算明文消息的 Keccak-256 摘要（32 字节）。
//
// # 为什么必须先哈希再签名
//
// crypto.Sign 硬性要求输入恰好 32 字节，且 ECDSA 本身签的是"哈希"而不是"原文"。
// 直接喂原文会 panic（cgo 版本）或直接报错（nocgo 版本）。
//
// # 为什么用 Keccak-256 而不是 SHA3-256
//
// 与 address.go 保持一致：以太坊用的是 Legacy Keccak（填充 0x01），
// 不是 NIST SHA3-256（填充 0x06）。两者输出完全不同。
//
// # 注意：EIP-191 前缀不在这里
//
// 本函数签的是"消息哈希"本身。以太坊的 personal_sign / eth_sign 会先加
// "\x19Ethereum Signed Message:\n" + 长度前缀再哈希（EIP-191），
// 以防止签名被当作交易签名重放。本包不做这层处理，
// 调用方若要模拟 eth_sign，必须自行拼接前缀。
func MessageHash(message string) []byte {
	return keccak256([]byte(message))
}

// Sign 用十六进制私钥对明文消息签名，返回带 "0x" 前缀的 65 字节十六进制签名。
//
// # 返回格式
//
//	"0x" + hex(R || S || V)
//
// R、S 各 32 字节，V 为 1 字节恢复码。
//
// # V 是 0/1，不是 27/28
//
// go-ethereum 的 crypto.Sign 内部调用 libsecp256k1 的 recoverable 签名，
// 其 V 原本是 27/28（27 + recid），geth 减去 27 后返回【0/1】。
// 恢复时 SigToPub 内部会自己加回 27，所以调用方不要手动加减，
// 更不要把 27/28 塞回去（会被判为非法 recovery id）。
//
// 与旧版以太坊签名约定（eth_sign 返回 27/28）混用是常见 bug 来源。
//
// # 私钥不会被保留在返回值中
//
// 私钥只作为入参使用，函数返回后不留下任何副本，调用方也不应把它写进日志。
func Sign(privateKey string, message string) (string, error) {
	pk, err := parsePrivateKey(privateKey)
	if err != nil {
		return "", err
	}

	// 必须先哈希：crypto.Sign 只接受 32 字节。
	hash := MessageHash(message)

	sig, err := crypto.Sign(hash, pk)
	if err != nil {
		return "", fmt.Errorf("evm: sign: %w", err)
	}
	if len(sig) != SignatureLength {
		// 理论上不会发生：geth 的 Sign 固定返回 65 字节。
		return "", fmt.Errorf("%w: want %d bytes, got %d", ErrInvalidSignature, SignatureLength, len(sig))
	}

	return "0x" + hex.EncodeToString(sig), nil
}

// RecoverAddress 从签名中恢复签名者地址，返回 EIP-55 校验和形式。
//
// # 流程
//
//	签名 hex → [R||S||V] 65 字节 → crypto.SigToPub(消息哈希, 签名) → 公钥
//	→ 公钥 → Keccak → 末 20 字节 → EIP-55
//
// # 注意 message 必须是【原消息】
//
// 恢复时用的是同一个哈希。若传入被篡改过的消息，哈希不同，
// 恢复出的公钥会变成另一个（几乎无关的）公钥，地址自然不同。
// 这正是"消息被改一个字节"的反例所验证的行为。
//
// # 恢复可能失败
//
// 极端情况下（消息哈希被换成不合法值）恢复会返回错误。
// 调用方若只关心"签名者是不是这个地址"，应使用 VerifySignature ——
// 它把恢复失败也归一为"不匹配"。
func RecoverAddress(signature string, message string) (string, error) {
	sig, err := decodeSignature(signature)
	if err != nil {
		return "", err
	}

	pub, err := crypto.SigToPub(MessageHash(message), sig)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrSignatureRecovery, err)
	}

	return toChecksumAddress(publicKeyToAddress(pub)), nil
}

// VerifySignature 校验签名是否由 expectedAddress 对应的私钥对 message 签署。
//
// # 语义
//
// 返回 true 表示：能从签名中恢复出公钥，且该公钥派生出的地址 == expectedAddress。
// 恢复失败也返回 false（而不是 error）——对调用方来说，"对不上"和"恢复不出来"
// 都是"签名无效"，没必要区分。
//
// 地址比较用 EIP-55 形式；expectedAddress 传全小写或校验和形式都可以
// （内部统一转成校验和形式再比）。
//
// # 这就是"恢复公钥再比地址"
//
// 见文件头注释：ECDSA 签名不携带公钥，地址又是公钥的单向哈希，
// 唯一路径就是"签名 → 公钥 → 地址 → 比较"。
func VerifySignature(signature string, message string, expectedAddress string) (bool, error) {
	recovered, err := RecoverAddress(signature, message)
	if err != nil {
		// 恢复失败 = 签名对不上，视为不匹配而非错误。
		if errors.Is(err, ErrSignatureRecovery) || errors.Is(err, ErrInvalidSignature) {
			return false, nil
		}
		return false, err
	}

	want, ok := ChecksumEIP55(expectedAddress)
	if !ok {
		return false, fmt.Errorf("%w: %s", ErrInvalidAddressLength, expectedAddress)
	}

	return recovered == want, nil
}

// decodeSignature 解析十六进制签名为 65 字节的 [R||S||V]。
//
// # 校验点
//
//   - 允许可选的 "0x"/"0X" 前缀；
//   - 十六进制长度必须是 130 个字符（65 字节）；
//   - 解码后长度必须是 65。
//
// 少一个字节（64 字节的 [R||S]）会被拒绝：crypto.SigToPub 需要含 V 的版本。
func decodeSignature(signature string) ([]byte, error) {
	s := strings.TrimSpace(signature)
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		s = s[2:]
	}
	if len(s) != SignatureLength*2 {
		return nil, fmt.Errorf("%w: want %d hex characters, got %d", ErrInvalidSignature, SignatureLength*2, len(s))
	}
	raw := make([]byte, SignatureLength)
	if _, err := hex.Decode(raw, []byte(s)); err != nil {
		return nil, fmt.Errorf("%w: not valid hex: %v", ErrInvalidSignature, err)
	}
	return raw, nil
}
