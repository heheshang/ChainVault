// Package evm 提供以太坊地址派生、EIP-55 校验和、签名与 ERC-20 解码。
//
// 之所以不用 go-ethereum 的 common.Address.Hex() 就算了，而是自己实现一遍：
// 我们要的是【严格校验】。common.IsHexAddress 只查长度与 hex 合法性，
// 完全不看大小写校验和 —— 改一个字母的大小写就能骗过它，
// 而用户看到的地址与实际地址不同。在白名单、多签、跨链场景这是真实风险。
//
// 派生链路：
//
//	私钥 → (曲线标量乘) → 公钥 SEC1 未压缩 65B → keccak256(X||Y) → 末 20B → EIP-55
//
// 两个必须记住的点：
//
//   - 以太坊用的是 Keccak-256（原始 Keccak 填充 0x01），不是 SHA3-256（0x06）。
//     两者输出毫无关联，混用是静默错误：不 panic、不报错，只是所有地址都错。
//   - 哈希输入是 64 字节的 X||Y，必须去掉 0x04 前缀，且坐标定长补零到 32 字节。
//     用压缩公钥（33 字节）或 big.Int.Bytes()（省略前导零）都会得到错误地址。
package evm

import (
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
	"golang.org/x/crypto/sha3"
)

const (
	// AddressLength 是以太坊地址的字节长度（20 字节 / 160 位）。
	AddressLength = 20
	// HexAddressLength 是带 0x 前缀的地址字符串长度（42）。
	HexAddressLength = 2 + AddressLength*2
	// PrivateKeyLength 是 secp256k1 私钥的字节长度（32）。
	PrivateKeyLength = 32
)

var (
	// ErrInvalidAddressLength 表示地址长度不是 40 个十六进制字符。
	ErrInvalidAddressLength = errors.New("evm: address must be 40 hex characters")
	// ErrInvalidAddressHex 表示地址含有非十六进制字符。
	ErrInvalidAddressHex = errors.New("evm: address contains non-hex characters")
	// ErrInvalidChecksum 表示地址的大小写与 EIP-55 校验和不一致。
	ErrInvalidChecksum = errors.New("evm: address has an invalid eip-55 checksum")
	// ErrInvalidPrivateKey 表示私钥格式非法（长度、十六进制或超出曲线范围）。
	ErrInvalidPrivateKey = errors.New("evm: invalid private key")
)

// keccak256 计算以太坊使用的 Keccak-256 摘要。
//
// 必须用 sha3.NewLegacyKeccak256()。sha3.New256() 是 NIST 标准化后的 SHA3-256，
// 与 Keccak-256 只差填充末字节（0x06 vs 0x01），但输出完全不同。
func keccak256(data ...[]byte) []byte {
	h := sha3.NewLegacyKeccak256()
	for _, d := range data {
		h.Write(d)
	}
	return h.Sum(nil)
}

// uncompressedPubKey 返回 SEC1 未压缩公钥 [0x04 || X(32B) || Y(32B)]，共 65 字节。
//
// 用 crypto.FromECDSAPub 而不是手写 big.Int.FillBytes：
// 它已经是定长补零的 SEC1 编码，且不依赖已弃用的 ecdsa.PublicKey.X/Y 字段。
func uncompressedPubKey(pub *ecdsa.PublicKey) []byte {
	return crypto.FromECDSAPub(pub)
}

// publicKeyToAddress 推导 20 字节地址：
//
//	address = keccak256(X || Y)[12:32]
//
// 注意去掉 0x04 前缀再哈希。喂 33 字节压缩公钥或未去前缀的 65 字节都会算错，
// 且三种错误输入算出的地址完全不同 —— 出错时没有人会报错。
func publicKeyToAddress(pub *ecdsa.PublicKey) []byte {
	uncompressed := uncompressedPubKey(pub)
	sum := keccak256(uncompressed[1:])
	return sum[len(sum)-AddressLength:]
}

// toChecksumAddress 计算 20 字节地址的 EIP-55 形式（带 0x 前缀）。
//
// 算法：对【小写十六进制字符串】（不是解码后的字节）做 Keccak-256，
// 第 i 个字符按哈希第 i 个半字节决定大小写（半字节 >= 8 且是字母则大写）。
//
// 哈希 20 字节原始地址而不是字符串，是 EIP-55 最常被实现错的地方。
func toChecksumAddress(addr []byte) string {
	lower := hex.EncodeToString(addr)
	sum := keccak256([]byte(lower))

	out := make([]byte, 0, HexAddressLength)
	out = append(out, '0', 'x')
	for i := 0; i < len(lower); i++ {
		c := lower[i]
		var nibble byte
		if i%2 == 0 {
			nibble = sum[i/2] >> 4
		} else {
			nibble = sum[i/2] & 0x0f
		}
		if nibble >= 8 && c >= 'a' && c <= 'f' {
			c = c - 'a' + 'A'
		}
		out = append(out, c)
	}
	return string(out)
}

// ChecksumEIP55 校验地址并返回其 EIP-55 形式。
//
// 判定三分支：
//
//	与校验和完全一致     → 接受，原样返回
//	全小写              → 视为「未提供校验和」，接受并规范化
//	全大写 / 错误混排    → 拒绝
//
// 全大写被拒是因为它既不满足「全小写」，也不等于按 EIP-55 算出的形式。
// 前缀接受 0x 与 0X，输出永远是 0x。
func ChecksumEIP55(addr string) (string, bool) {
	s := strings.TrimSpace(addr)
	if !strings.HasPrefix(s, "0x") && !strings.HasPrefix(s, "0X") {
		return "", false
	}
	body := s[2:]
	if len(body) != AddressLength*2 {
		return "", false
	}
	raw := make([]byte, AddressLength)
	if _, err := hex.Decode(raw, []byte(body)); err != nil {
		return "", false
	}

	expected := toChecksumAddress(raw)
	expectedBody := expected[2:]
	switch {
	case body == expectedBody:
		return expected, true
	case body == strings.ToLower(body):
		return expected, true
	default:
		return "", false
	}
}

// parsePrivateKey 解析十六进制私钥（允许 0x 前缀）。
//
// 三层校验缺一不可：长度 → hex.Decode → crypto.ToECDSA。
// 第三层拦的是「格式合法但无效」的私钥：全零私钥能通过前两层，
// 但标量乘结果是无穷远点，没有对应公钥；d >= N 则私钥表示不唯一。
func parsePrivateKey(privateKey string) (*ecdsa.PrivateKey, error) {
	s := strings.TrimSpace(privateKey)
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		s = s[2:]
	}
	if len(s) != PrivateKeyLength*2 {
		return nil, fmt.Errorf("%w: want %d hex characters, got %d", ErrInvalidPrivateKey, PrivateKeyLength*2, len(s))
	}
	raw := make([]byte, PrivateKeyLength)
	if _, err := hex.Decode(raw, []byte(s)); err != nil {
		return nil, fmt.Errorf("%w: not valid hex: %v", ErrInvalidPrivateKey, err)
	}
	// ToECDSA 校验 0 < d < N，并顺带把公钥坐标填进 priv.PublicKey。
	pk, err := crypto.ToECDSA(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPrivateKey, err)
	}
	return pk, nil
}

// GetAddressFromPrivateKey 从十六进制私钥派生 EIP-55 地址。
func GetAddressFromPrivateKey(privateKey string) (string, error) {
	pk, err := parsePrivateKey(privateKey)
	if err != nil {
		return "", err
	}
	return toChecksumAddress(publicKeyToAddress(&pk.PublicKey)), nil
}

// GetAddressFromPrivateKeyFile 从文件读取十六进制私钥并派生 EIP-55 地址。
//
// 文件格式是【纯 hex 文本】（64 个 ASCII 字符，尾部不允许有多余内容），
// 不是 geth 的 v3 Keystore JSON —— 后者要用 keystore.DecryptKey 加口令解密。
func GetAddressFromPrivateKeyFile(privateKeyFile string) (string, error) {
	pk, err := crypto.LoadECDSA(privateKeyFile)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPrivateKey, err)
	}
	return toChecksumAddress(publicKeyToAddress(&pk.PublicKey)), nil
}
