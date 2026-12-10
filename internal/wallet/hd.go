// 本文件是 HD 钱包派生（蓝图 T7.1）：BIP39 助记词 → seed → BIP32 主密钥 → BIP44 路径。
//
// # 整条链路
//
//	助记词(12~24 个英文单词) ──BIP39 PBKDF2-HMAC-SHA512──► seed (64 字节)
//	                                                        │
//	                              BIP32: HMAC-SHA512("Bitcoin seed", seed)
//	                                                        ▼
//	                                               主私钥 k + 主链码 c
//	                                                        │
//	     m / 44' / 60' / 0' / 0 / i      （每层 CKDpriv：HMAC-SHA512(c, ...)）
//	                                                        ▼
//	                                                 第 i 个账户私钥
//	                                                        │
//	                                          secp256k1: Q = k·G
//	                                                        ▼
//	                                          Keccak256(X||Y)[12:] → 地址
//
// 与 internal/evm 的分工：地址的最后一步（公钥 → Keccak → 末 20 字节 → EIP-55）
// 与签名模块共用同一条实现，保证「派生出来的地址」和「签出来的地址」逐字节同构。
//
// # BIP44 路径里每一段是什么
//
//	44'  purpose：BIP44 的固定标识
//	60'  coin type：60 = 以太坊（比特币是 0）。SLIP-44 注册表定义。
//	0'   account：一个助记词可以管多个"账户"（不同的资金池/租户）
//	0    change：0 = 外部链（收付款地址），1 = 内部链（找零）。
//	     以太坊没有找零概念，行业惯例只使用 0；用 1 派生出的地址
//	     同样合法，但不会和任何工具对得上。
//	i    address index：第 i 个地址
//
// 带撇号（'）的是 hardened 派生：子密钥 = 父私钥 + HMAC(...)，子密钥无法由
// 父【公钥】推出。change / address 两段通常是非 hardened，这样只需要交付
// 扩展公钥（xpub）就能在观察侧派生出所有收款地址、而拿不到私钥。
//
// # 为什么路径写错时必须报错
//
// 「少一级」的路径不会让派生失败 —— BIP32 对任意深度都定义良好，
// m/44'/60'/0'/0 本身就是一个合法的私钥。错误只在【语义】上：
// 它对应的不是"第 0 个地址"，而是另一个完全不同的、看起来同样正常的账户。
// 如果实现默默接受，最坏的情况是把资产转到自己「以为」是热钱包、
// 实际却是另一个私钥的地址上。因此本包把路径解析成固定形状的段列表，
// 深度不对、有非数字段、字段越界、缺 hardened 标记，一律返回错误。
//
// # 助记词的生命周期
//
// 助记词只在 DeriveAddress / MasterFromMnemonic 这次调用里存在：
// 拼出 seed 后立即清零 seed，返回前清零扩展私钥。字符串本身不可清零
// （Go 字符串不可变），所以更严格的做法是调用方把助记词放在 []byte 里，
// 用完自己清零；本包能保证的是「除调用方持有的那份之外，不再留副本」。
package wallet

import (
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/btcsuite/btcd/btcutil/hdkeychain"
	"github.com/btcsuite/btcd/chaincfg"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/tyler-smith/go-bip39"

	"github.com/kiven/chain/vault/internal/evm"
)

// ============================================================
// 路径
// ============================================================

// DefaultPathPrefix 是 BIP44 以太坊默认路径的前四段（不含最后的地址下标）。
const DefaultPathPrefix = "m/44'/60'/0'/0"

// AddressIndexLimit 是地址下标（最后一段）的上限。
//
// 非 hardened 段的 index 必须是 [0, 2^31)，2^31 起是 hardened 区。
// 本包把整个非 hardened 区间都视为合法下标。
const AddressIndexLimit = uint32(hdkeychain.HardenedKeyStart)

// PathSegment 是解析后的一段路径。
type PathSegment struct {
	// Index 是段号（不含 hardened 标记）。
	Index uint32
	// Hardened 表示该段是否带撇号。
	Hardened bool
}

// String 返回段的标准写法："44'" / "0"。
func (s PathSegment) String() string {
	if s.Hardened {
		return strconv.FormatUint(uint64(s.Index), 10) + "'"
	}
	return strconv.FormatUint(uint64(s.Index), 10)
}

// childIndex 把段转成 hdkeychain.Derive 需要的下标。
//
// hardened 段必须加上 HardenedKeyStart（2^31），这是 BIP32 的编码约定：
// 同一个数字 44 与 44' 在派生算法里走完全不同的分支（后者用私钥而不是公钥
// 参与 HMAC），只是共用同一个整数空间，靠最高位区分。
func (s PathSegment) childIndex() uint32 {
	if s.Hardened {
		return s.Index + hdkeychain.HardenedKeyStart
	}
	return s.Index
}

// Path 是一条解析并校验过的 BIP32 路径。
//
// 零值是"空路径"，只在 ParsePath 出错时出现；合法路径至少有一段。
type Path struct {
	segments []PathSegment
}

// Segments 返回路径段的副本。
func (p Path) Segments() []PathSegment {
	out := make([]PathSegment, len(p.segments))
	copy(out, p.segments)
	return out
}

// Depth 返回路径段数（m 的深度是 0）。
func (p Path) Depth() int { return len(p.segments) }

// String 返回规范化的路径文本，如 m/44'/60'/0'/0/0。
func (p Path) String() string {
	var b strings.Builder
	b.WriteString("m")
	for _, s := range p.segments {
		b.WriteByte('/')
		b.WriteString(s.String())
	}
	return b.String()
}

// ErrInvalidPath 表示路径文本或形状不合法。
var ErrInvalidPath = errors.New("wallet: invalid derivation path")

// ParsePath 解析 "m/44'/60'/0'/0/0" 形式的路径。
//
// 接受 "m/" 或 "M/" 开头（BIP32 规范两种都合法），接受撇号与字母 h/H
// 作为 hardened 标记（' 是规范写法，h 是一些工具的输出）。拒绝：
// 不以 m 开头、空段、非数字段、数字溢出、带硬化的段号 >= 2^31。
func ParsePath(path string) (Path, error) {
	s := strings.TrimSpace(path)
	if s == "" {
		return Path{}, fmt.Errorf("%w: empty", ErrInvalidPath)
	}
	parts := strings.Split(s, "/")
	if len(parts) == 0 || (parts[0] != "m" && parts[0] != "M") {
		return Path{}, fmt.Errorf("%w: %q must start with m/", ErrInvalidPath, path)
	}
	segs := make([]PathSegment, 0, len(parts)-1)
	for n, part := range parts[1:] {
		seg, err := parseSegment(part)
		if err != nil {
			return Path{}, fmt.Errorf("%w: segment %d %q: %v", ErrInvalidPath, n+1, part, err)
		}
		segs = append(segs, seg)
	}
	return Path{segments: segs}, nil
}

func parseSegment(part string) (PathSegment, error) {
	if part == "" {
		return PathSegment{}, errors.New("empty segment")
	}
	hardened := false
	switch last := part[len(part)-1]; last {
	case '\'', 'h', 'H':
		hardened = true
		part = part[:len(part)-1]
	}
	v, err := strconv.ParseUint(part, 10, 32)
	if err != nil {
		return PathSegment{}, fmt.Errorf("not a uint32: %q", part)
	}
	if hardened && v >= uint64(hdkeychain.HardenedKeyStart) {
		return PathSegment{}, fmt.Errorf("hardened index %d out of range", v)
	}
	if !hardened && v >= uint64(hdkeychain.HardenedKeyStart) {
		// 非 hardened 段落在 hardened 区，含义会被 childIndex 悄悄改写。
		return PathSegment{}, fmt.Errorf("index %d in hardened range without marker", v)
	}
	return PathSegment{Index: uint32(v), Hardened: hardened}, nil
}

// ValidateBIP44Path 校验路径是否是「以太坊 BIP44 地址路径」：
//
//	m / 44' / 60' / <account>' / <change> / <index>
//
// 即恰好 5 段，前 3 段 hardened 且依次是 44/60/account，
// change 只能是 0 或 1，index 是非 hardened 且 < AddressIndexLimit。
//
// 这是「路径写错会报错而不是静默返回错误地址」的落点：
// m/44'/60'/0'/0（少一级）只有 4 段 → 报错；
// m/44'/60'/0/0/0（account 忘了 hardened）→ 报错；
// m/44'/60'/0'/2/0（change=2）→ 报错。
func ValidateBIP44Path(p Path) error {
	if len(p.segments) != 5 {
		return fmt.Errorf("%w: ethereum address path needs 5 levels m/44'/60'/account'/change/index, got %d: %s",
			ErrInvalidPath, len(p.segments), p)
	}
	// 前两段是固定值，第三段（account）只要求 hardened、值任意。
	fixed := []struct {
		index uint32
		name  string
	}{
		{44, "purpose"},
		{60, "coin type"},
	}
	for i, w := range fixed {
		seg := p.segments[i]
		if !seg.Hardened || seg.Index != w.index {
			return fmt.Errorf("%w: level %d (%s) must be %d', got %s",
				ErrInvalidPath, i+1, w.name, w.index, seg)
		}
	}
	if !p.segments[2].Hardened {
		return fmt.Errorf("%w: account level must be hardened, got %s", ErrInvalidPath, p.segments[2])
	}
	if p.segments[3].Hardened || p.segments[3].Index > 1 {
		return fmt.Errorf("%w: change level must be 0 or 1 (non-hardened), got %s", ErrInvalidPath, p.segments[3])
	}
	if p.segments[4].Hardened || p.segments[4].Index >= AddressIndexLimit {
		return fmt.Errorf("%w: address index must be < %d and non-hardened, got %s",
			ErrInvalidPath, AddressIndexLimit, p.segments[4])
	}
	return nil
}

// ============================================================
// 主密钥
// ============================================================

// ErrInvalidMnemonic 表示助记词不合法（词数、词表、校验和）。
var ErrInvalidMnemonic = errors.New("wallet: invalid mnemonic")

// Master 是 BIP32 主密钥，外形与 hdkeychain.ExtendedKey 的私有部分一致。
//
// 它的存在意义是「只算一次」：127 次派生共享同一个 HMAC-SHA512 主密钥推导，
// 而不是每次派生都从助记词重新 PBKDF2（PBKDF2 迭代 2048 次，是整条链路里
// 最贵的一步）。
type Master struct {
	key *hdkeychain.ExtendedKey
}

// MasterFromMnemonic 把助记词转成 BIP39 seed，再转成 BIP32 主密钥。
//
// 助记词不合法时返回 ErrInvalidMnemonic。返回的 Master 在使用完毕后
// 应调用 Zero。
func MasterFromMnemonic(mnemonic string) (*Master, error) {
	if !bip39.IsMnemonicValid(mnemonic) {
		return nil, ErrInvalidMnemonic
	}
	// 空 passphrase：BIP39 允许附加 passphrase 参与 PBKDF2，
	// 它等价于"第 25 个词"。本项目不使用，但它是一个真实存在的产品特性：
	// 同一个助记词 + 不同 passphrase = 完全不同的钱包。
	seed := bip39.NewSeed(mnemonic, "")
	defer wipe(seed)

	m, err := NewMasterFromSeed(seed)
	if err != nil {
		return nil, err
	}
	return m, nil
}

// NewMasterFromSeed 从 16~64 字节的 seed 构造主密钥。
//
// seed 不会被清零（它属于调用方），调用方自己负责。
func NewMasterFromSeed(seed []byte) (*Master, error) {
	key, err := hdkeychain.NewMaster(seed, &chaincfg.MainNetParams)
	if err != nil {
		return nil, fmt.Errorf("wallet: master key from seed: %w", err)
	}
	return &Master{key: key}, nil
}

// Zero 清零主密钥。
func (m *Master) Zero() {
	if m != nil && m.key != nil {
		m.key.Zero()
		m.key = nil
	}
}

// Derive 沿路径派生，返回该路径上的私钥。
//
// 返回值是独立的 *ecdsa.PrivateKey，与 Master 的生命周期无关；
// 路径上每一级扩展私钥在派生后立即清零。
func (m *Master) Derive(p Path) (*ecdsa.PrivateKey, error) {
	if m == nil || m.key == nil {
		return nil, errors.New("wallet: master key is zeroed")
	}
	cur := m.key
	owned := false // cur 是否是我们自己派生出来、需要清零的中间节点
	defer func() {
		if owned && cur != nil {
			cur.Zero()
		}
	}()

	for _, seg := range p.segments {
		child, err := cur.Derive(seg.childIndex())
		if err != nil {
			return nil, fmt.Errorf("wallet: derive %s at %s: %w", p, seg, err)
		}
		if owned {
			cur.Zero()
		}
		cur = child
		owned = true
	}

	priv, err := cur.ECPrivKey()
	if err != nil {
		return nil, fmt.Errorf("wallet: extended key to private key: %w", err)
	}
	return priv.ToECDSA(), nil
}

// ============================================================
// 地址
// ============================================================

// DeriveAddress 派生第 i 个地址：路径 m/44'/60'/0'/0/i。
//
// i 的上限是 AddressIndexLimit。派生完成后助记词不在本包留下任何副本
// （seed 与中间扩展私钥都已清零）。
func DeriveAddress(mnemonic string, i uint32) (common.Address, error) {
	p, err := AddressPath(i)
	if err != nil {
		return common.Address{}, err
	}
	m, err := MasterFromMnemonic(mnemonic)
	if err != nil {
		return common.Address{}, err
	}
	defer m.Zero()
	return m.DeriveAddress(p)
}

// AddressPath 构造并校验 m/44'/60'/0'/0/i。
func AddressPath(i uint32) (Path, error) {
	p, err := ParsePath(DefaultPathPrefix + "/" + strconv.FormatUint(uint64(i), 10))
	if err != nil {
		return Path{}, err
	}
	if err := ValidateBIP44Path(p); err != nil {
		return Path{}, err
	}
	return p, nil
}

// DeriveAddress 在已校验的路径上派生地址。
func (m *Master) DeriveAddress(p Path) (common.Address, error) {
	if err := ValidateBIP44Path(p); err != nil {
		return common.Address{}, err
	}
	priv, err := m.Derive(p)
	if err != nil {
		return common.Address{}, err
	}
	defer zeroECDSAKey(priv)
	return AddressFromPrivateKey(priv), nil
}

// AddressFromPrivateKey 由私钥计算地址：Keccak256(未压缩公钥 X||Y)[12:]。
//
// 直接复用 go-ethereum 的 crypto.PubkeyToAddress，语义与 internal/evm 相同
// （那边是自实现版本，用于教学与校验和；这里只需要结果正确）。
func AddressFromPrivateKey(priv *ecdsa.PrivateKey) common.Address {
	return crypto.PubkeyToAddress(priv.PublicKey)
}

// ChecksumHex 返回地址的 EIP-55 校验和形式（复用 internal/evm 的实现）。
func ChecksumHex(a common.Address) string {
	s, ok := evm.ChecksumEIP55(a.Hex())
	if !ok {
		return a.Hex()
	}
	return s
}

// ============================================================
// 内存清理
// ============================================================

// wipe 用零填充切片。
//
// Go 的编译器原则上可以优化掉"对不会再被读的变量清零"，
// 但这里传的是切片的元素，切片本身在调用方还会被读取，优化不掉。
func wipe(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

// zeroECDSAKey 清零私钥的标量表示。
//
// ecdsa.PrivateKey.D 是 *big.Int，把底层字节清零后置零。
// 注意：Go 的 GC 不保证副本不存在，这是"尽力而为"的清理，
// 真正的保证来自 HSM/KMS（见 T7.2 的自问）。
func zeroECDSAKey(k *ecdsa.PrivateKey) {
	if k == nil {
		return
	}
	// Go 1.26 起 ecdsa.PrivateKey.D 已弃用（修改原始值可能破坏内部优化）。
	// 这里只在「用完之后」清零，不再有任何后续运算依赖这把密钥，
	// 所以局部抑制 SA1019 是有意的：目的是减少秘密在堆上停留的时间。
	//nolint:staticcheck // SA1019: 用完即弃的清零，见上
	k.D.SetInt64(0)
}

// PrivateKeyHex 返回私钥的 64 字符小写 hex（不带 0x）。
//
// 只给需要序列化私钥的调用方（如信封加密的测试）用：私钥一旦变成字符串，
// 就无法被清零，调用方必须自己保证它不落日志、不落盘。
func PrivateKeyHex(priv *ecdsa.PrivateKey) string {
	return hex.EncodeToString(crypto.FromECDSA(priv))
}

// PrivateKeyFromHex 解析 64 字符 hex 私钥。
func PrivateKeyFromHex(s string) (*ecdsa.PrivateKey, error) {
	raw, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("wallet: private key is not hex: %w", err)
	}
	priv, err := crypto.ToECDSA(raw)
	wipe(raw)
	if err != nil {
		return nil, fmt.Errorf("wallet: private key: %w", err)
	}
	return priv, nil
}

// derivePrivateKey 派生指定下标的私钥。
func derivePrivateKey(mnemonic string, i uint32) (*ecdsa.PrivateKey, error) {
	p, err := AddressPath(i)
	if err != nil {
		return nil, err
	}
	m, err := MasterFromMnemonic(mnemonic)
	if err != nil {
		return nil, err
	}
	defer m.Zero()
	return m.Derive(p)
}

// DerivePrivateKey 派生第 i 个地址的私钥（m/44'/60'/0'/0/i）。
//
// 与 DeriveAddress 走同一条路径，所以「派生出的地址」与「私钥算出的地址」
// 必然一致；调用方用完必须清零（zeroECDSAKey / ZeroKey）。
func DerivePrivateKey(mnemonic string, i uint32) (*ecdsa.PrivateKey, error) {
	return derivePrivateKey(mnemonic, i)
}

// ZeroKey 清零私钥的标量表示（导出给 wallet 之外的装配层用）。
func ZeroKey(k *ecdsa.PrivateKey) { zeroECDSAKey(k) }
