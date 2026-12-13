// 本文件实现「消息 → 哈希 → 签名 → 恢复公钥 → 比地址」这条链路。
//
//	明文 ──► Keccak-256 ──► 32B 哈希 ──► crypto.Sign ──► 65B [R||S||V]
//	                                                        │ SigToPub
//	                         地址 ◄── Keccak 末 20B ◄── 公钥 ◄─┘
//	                         与派生地址比较
//
// # 为什么是「恢复公钥再比地址」，而不是「拿地址直接验签」
//
// 这是 ECDSA 的结构性事实，不是实现偏好：签名 (R, S) 本身不携带公钥。
//
//	R = k·G                          （k 是每次签名的随机 nonce）
//	S = k⁻¹(z + R·d) mod N            （z 是消息哈希，d 是私钥）
//
// 验签需要公钥 Q（验证 z·G == R·Q + S·G），而地址只是公钥哈希的末 20 字节，
// 无法反推回公钥。所以只有两条路：持有公钥时直接验签；只有签名时，
// 用恢复码 V 从 4 个候选点里反推出公钥，再比地址。
//
// 以太坊交易走第二条：节点只收到签名，sender 地址必须从签名反推。
//
// # 三个必须记住的坑
//
//  1. crypto.Sign 只接受恰好 32 字节的哈希（喂原文会 panic），所以必须先哈希。
//  2. crypto.Sign 返回的 V 是 0/1，不是交易里常见的 27/28
//     （geth 内部已减掉 27）。本包保留 0/1 并明确标注，避免混用。
//  3. crypto.SigToPub 要求 65 字节 [R||S||V]；64 字节或 V >= 4 都会报错。
//
// 本包是薄封装：签名与恢复交给 geth 的 crypto.Sign / SigToPub，
// 地址派生复用 address.go 的实现，保证全链路同构。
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
