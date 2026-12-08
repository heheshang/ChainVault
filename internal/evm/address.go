// Package evm 提供以太坊地址派生与 EIP-55 校验和相关的纯函数实现。
//
// 本包刻意不直接依赖 go-ethereum 的 common.Address.Hex() 来生成校验和地址，
// 而是自己实现 Keccak-256 与 EIP-55 大小写混排算法，以便于验证语义。
//
// 关键点：以太坊用的是 Keccak-256（原始 Keccak 填充），不是标准 SHA3-256。
// 两者填充规则不同、输出不同，混用会导致所有派生地址全错。
// go-ethereum 内部同样使用 keccak.NewLegacyKeccak256()，与此一致。
//
// # 整体链路
//
//	                    ┌─ hex 字符串私钥 ──► parsePrivateKey ──┐
//	                    │                        (长度/hex/曲线范围) │
//	                    │                                        ▼
//	                    │                            ecdsa.PrivateKey
//	                    │                                        │ PublicKey
//	                    │                                        ▼
//	                    │                            uncompressedPubKey
//	                    │                            (0x04||X||Y, 65B)
//	                    │                                        │ 去前缀
//	                    │                                        ▼
//	                    │                                     keccak256
//	                    │                                        │ 取末20字节
//	                    │                                        ▼
//	                    │                                  20 字节地址
//	                    │                                        ▼
//	                    └──────────────────────────► toChecksumAddress ──► EIP-55 字符串
//	crypto.LoadECDSA ─┘
//
// 校验方向（入站）则是反向使用同一套原语：
//
//	输入地址串 ──► ChecksumEIP55 ──► hex.Decode ──► 20 字节地址 ──► toChecksumAddress
//	                  │
//	                  └── 匹配期望校验和 / 全小写 → 规范化为 EIP-55 形式
//
// # 术语表
//
// 本文件与以太坊/EVM 相关，下文出现的专有名词在此集中解释一次。
//
// # EVM / Ethereum
//
// EVM = Ethereum Virtual Machine，以太坊虚拟机。执行智能合约字节码的确定性解释器。
// 本包只关心 EVM 生态的"地址"表示，不涉及合约执行。
//
// # 地址（Address）
//
// 以太坊账户标识，20 字节（160 位）。可写为 40 个十六进制字符，通常带 "0x" 前缀。
// 它是公钥的派生物，不是随机生成的 ID，也没有中心化的注册表 ——
// 任何人都能推导出任何私钥对应的地址，无需向链上登记。
//
// # 私钥（Private Key）
//
// 32 字节（256 位）随机数，范围 0 < d < N（N 为 secp256k1 曲线阶）。
// 拥有私钥即拥有该地址上资产的完全控制权。私钥永不落链、不可找回。
//
// # 公钥（Public Key）
//
// 曲线上的一点 (X, Y)，各 32 字节。由私钥通过椭圆曲线标量乘 d·G 得出
// （G 是基点）。推导是单向的：无法从公钥反推私钥。
//
// # secp256k1
//
// 以太坊使用的椭圆曲线。特点：a=0, b=7 的短 Weierstrass 曲线
// y² = x³ + 7，定义在素域 F_p (p = 2²⁵⁶ - 2³² - 977) 上，
// 阶 N ≈ 2²⁵⁶。选择它主要是因为缺乏高效的对数表实现，
// 抗量子能力弱（理论上可被 Shor 算法破解），但对当前算力完全够用。
//
// # ECDSA
//
// Elliptic Curve Digital Signature Algorithm，椭圆曲线数字签名算法。
// 用私钥签名、公钥验签。Go 标准库 crypto/ecdsa 提供实现，
// 本包通过它间接使用（crypto.ToECDSA / crypto.LoadECDSA）。
//
// # ECDSA 私钥对象 (ecdsa.PrivateKey)
//
// Go 标准库结构体，含两个关键字段：
//
//	D *big.Int            私钥标量 d
//	PublicKey ecdsa.PublicKey  公钥，含大整数坐标 X、Y 与曲线参数 Curve
//
// 注意 PublicKey 是【值】类型而非指针，所以取地址时写 &pk.PublicKey。
//
// # 曲线阶 N
//
// secp256k1 上点的个数，是群阶。私钥 d 必须落在 (0, N) 内：
// d = 0 无效（无穷远点）；d >= N 会导致同一私钥有多种表示（模 N 等价），
// 造成密钥混淆。crypto.ToECDSA 强制此约束。
//
// # Keccak-256
//
// 以太坊的哈希函数，输出 32 字节。基于 Keccak 竞赛获胜方案，
// 2014 年 NIST 定稿时填充规则被改成 0x06，即 SHA3-256。
// 以太坊沿用改动前的原始版本（填充 0x01），故称 Legacy Keccak。
//
// # SHA3-256
//
// NIST FIPS 202 标准版 SHA-3。与 Keccak-256 结构完全相同，
// 仅填充末字节不同（0x06 vs 0x01）。两者哈希值毫无关联，不可互换。
//
// # Sponge（海绵构造）
//
// Keccak/SHA-3 把任意长度输入映射为固定长度输出的结构。
// 1600-bit 状态分成【速率 r = 1088 bit】与【容量 c = 512 bit】两部分：
// 吸收阶段把消息异或进速率区，每 136 字节做一次 Keccak-f[1600] 置换；
// 挤出阶段从速率区取输出，不够再置换一次继续挤。
// 容量区不直接输出，它编码了消息长度 —— 这就是"海绵记住吸了多少水"的含义。
//
// # 填充 / Padding
//
// sponge 吸收阶段末尾用于吸收"消息已结束"信号并消除长度歧义的比特模式。
// pad10*1 = 先填 0x01，再置末字节最高位：
// Keccak 末字节 0x01，SHA3 末字节 0x06。这是二者唯一的差异来源。
//
// # Domain Separation（域分离）
//
// 用不同的填充末字节区分同一算法的不同变体，保证
// "Keccak 的哈希" 与 "SHA3 的哈希" 数学上不可能碰撞，
// 即使精心构造也不行。
//
// # 半字节 / Nibble
//
// 4 bit，即一个字节的一半。Keccak 输出 32 字节 = 64 个半字节。
// EIP-55 用每个半字节的最高位决定一个字母的大写，故称"校验和"。
//
// # EIP-55
//
// Ethereum Improvement Proposal 55，地址的"校验和编码"提案。
// 定义了地址十六进制串的大小写混排规则，使其可被肉眼校验，
// 用来发现复制粘贴时的字符错误（尤其是 0/O、1/l 之类）。
// 注意它【不是】加密学校验和（不是 CRC/MD5），而是基于 Keccak 的编码方案。
//
// # EIP
//
// Ethereum Improvement Proposal，以太坊改进提案。EIP-55 定义校验和格式，
// EIP-155 定义带 chain ID 的交易签名（防重放）。
//
// # 校验和形式 / 无校验和形式
//
// 校验和形式：大小写混排，每个字母的大小写由哈希决定，如 0x5aAeb6053F3E...。
// 无校验和形式：全小写或全大写，不含校验和信息。EIP-55 只承认全小写为合法无校验和形式。
//
// # 截断（Truncation）
//
// Keccak 输出 32 字节，地址只取【后 20 字节】（即 [12:32]）。
// CREATE2 派生合约地址时用完全相同的截断方式。
//
// # SEC1 未压缩点格式
//
// 椭圆曲线公钥的标准编码（SEC1 §2.3.3）：0x04 || X(32B) || Y(32B)，共 65 字节。
// 压缩形式为 0x02/0x03 || X(32B)，共 33 字节（前缀编码 Y 的奇偶）。
// 地址派生【必须】用未压缩形式，且哈希前必须去掉 0x04 前缀。
//
// # 椭圆曲线（ECC）
//
// 本包地址推导的数学基础。以下内容解释本包为何需要 0 < d < N 约束、
// 为何公钥是 65 字节、为何地址是 20 字节。
//
// ## 曲线方程
//
// 椭圆曲线是一类满足特定条件的非奇次三次方程。以太坊用的是短 Weierstrass 形式：
//
//	y² = x³ + ax + b
//
// secp256k1 的参数为 a = 0, b = 7，即 y² = x³ + 7。
// 变量 x、y 取值于有限域 F_p（模 p 运算的整数），p 为素数：
//
//	p = 2²⁵⁶ - 2³² - 977
//	  = 115792089237316195423570985008687907853269984665640564039457584007908834671663
//
// "在曲线上" 意味着 x、y 代入方程后两边模 p 相等。
//
// ## 曲线上的"加法"与"乘法"
//
// 椭圆曲线的关键性质是它自带一套群运算，使"数的乘法"变成了"点的相加"。
//
// 定义几何加法（省略退化情形）：过 P、Q 两点作直线，交曲线于第三点 R；
// 取 R 关于 x 轴的对称点 R'，则 P + Q = R'。
// 若 P = Q，则用过 P 的【切线】代替直线。若 P = -Q，则结果为无穷远点 O。
//
// 由此定义标量乘：k·P = P + P + ... + P（k 次），k 为非负整数。
// 这正是"私钥 → 公钥"的全部操作：
//
//	公钥 Q = d · G
//
// G 是基点（generator），是固定不变的公开常量。
//
// ## 为什么单向
//
// 给定 Q 和 G，求 d 称为离散对数问题（Discrete Log Problem, DLP）。
// 在椭圆曲线上，DLP 没有已知的多项式时间通用解，
// 远快于暴力枚举的代价 —— 这就是公钥可以公开、而私钥必须保密的根本原因。
//
// 本包不涉及标量乘的实际计算：crypto.ToECDSA 内部已完成 d·G，
// 并把结果填入 priv.PublicKey.X / Y，本包只读取坐标。
//
// ## 阶 N 与 0 < d < N
//
// 曲线上的点构成一个有限循环群，群的【阶】N 就是点的总数。
// secp256k1 的阶：
//
//	N = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
//
// 群是循环的，意味着 d·G 对 d 取模 N 有周期性。于是：
//
//	d = 0   → 公钥为无穷远点 O，不是合法公钥（无对应地址）
//	d ≥ N   → d·G = (d mod N)·G，同一公钥有 N 种私钥表示，造成密钥混淆
//
// 所以私钥必须落在 (0, N) 开区间内，crypto.ToECDSA 强制此约束。
//
// ## secp256k1 的完整参数
//
//	名称    secp256k1
//	形式    y² = x³ + 7（短 Weierstrass，a = 0, b = 7）
//	素域    F_p，p = 2²⁵⁶ - 2³² - 977
//	阶 N    ≈ 2²⁵⁶（见上）
//	基点 G  (Gx, Gy) = (0x79BE667E..., 0x483ADA77...)
//	用途    secp256k1 是 SEC 2 标准曲线之一，"secp" = 256-bit prime field，
//	        "k" = Koblitz 曲线（1989 年由 Neal Koblitz 提出）。
//
// ## 为什么以太坊选 secp256k1
//
// 以太坊原本考虑过 secp256r1（ NIST P-256，即"曲线 P-256"），最终选了 secp256k1，
// 原因是 secp256r1 的专利与"高效对数表实现"存在合规与后门争议，
// 而 secp256k1 实现简单、无专利、且没有预计算表可被指为后门。
//
// 代价：secp256k1 的补点公式与求逆不如 NIST 曲线"优雅"，
// 但 libsecp256k1 用 C 实现配合 32 位/64 位优化，吞吐远超任何优雅性优势。
//
// 注意：secp256k1 的双线性对数问题（DLP）安全性约 128 bit，
// 与 SHA3-256 的 256-bit 输出并不矛盾 —— 私钥空间是 2²⁵⁶，
// 而攻破它需要解决 DLP，成本约 2¹²⁸ 次群运算。
//
// ## 抗量子性
//
// 椭圆曲线密码学【不】是抗量子的：Shor 算法可在多项式时间内求解 DLP，
// 足够大的量子计算机可以破解 ECDSA。
// 实用应对方案是"后量子迁移"（迁移到 Ed25519 / ML-DSA 等）或
// "混合签名"（同时用 ECDSA 与后量子方案签名，验证两者）。
// 以太坊的对应方案仍在研究阶段（如 EIP-xxxx 提案族）。
// 对本包而言，这意味着长期存储的签名资产需要预留迁移路径。
//
// ## 公钥的字节表示
//
// 曲线上的点 (X, Y) 在密码学代码里有两种标准编码（SEC1 §2.3.3）：
//
//	未压缩  0x04 || X(32B) || Y(32B)   共 65 字节
//	压缩    0x02/0x03 || X(32B)        共 33 字节
//
// 压缩形式省一半空间：只需存 X，Y 由曲线方程解出（两个根，用前缀的奇偶位区分）。
// 但地址派生【必须】用未压缩形式，因为哈希输入必须是完整的 64 字节 X||Y ——
// 若对压缩公钥去前缀后（只剩 32 字节 X）做 Keccak，得到的地址完全错误。
// 详见 publicKeyToAddress 的注释。
//
// ## 坐标字段与前导零
//
// X、Y 是 256 位整数，但在 SEC1 中必须编码为【定长 32 字节】，
// 高位不足时补零。big.Int.Bytes() 会省略前导零，因此必须用
// FillBytes(dst) 保证定长。详见 uncompressedPubKey 的注释。
//
// # 幂等（Idempotent）
//
// 同一操作执行一次或多次结果相同。本包的 ChecksumEIP55 满足
// ChecksumEIP55(ChecksumEIP55(x)) == ChecksumEIP55(x)。
//
// # 哨兵错误（Sentinel Error）
//
// 用 errors.New 定义的、可被 errors.Is 精确匹配的具名错误。
// 本包配合 fmt.Errorf("%w: ...") 包装，调用方既能用 errors.Is 分支处理，
// 又能读到细节文本。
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
	// AddressLength 是以太坊地址的字节长度。
	//
	// 以太坊地址固定 20 字节（160 位）。地址由公钥经 Keccak-256 后
	// 取末 20 字节得到，详见 publicKeyToAddress。
	AddressLength = 20
	// HexAddressLength 是带 "0x" 前缀的十六进制地址字符长度（2 + 20*2）。
	//
	// 即 42 —— "0x" 两个字符 + 40 个十六进制字符。
	HexAddressLength = 2 + AddressLength*2
	// PrivateKeyLength 是 secp256k1 私钥的字节长度（曲线阶 N 的字节长度）。
	//
	// secp256k1 的阶 N 约为 2^256，故私钥为 32 字节 = 64 个十六进制字符。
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
// 注意：这里必须使用 sha3.NewLegacyKeccak256()（原始 Keccak 填充），
// 而不是 sha3.New256()（NIST 标准化后的 SHA3-256）。
// 两者填充规则不同，输出完全不同；混用会导致所有派生地址错误。
//
// # Keccak-256 与 SHA3-256 的区别
//
// 两者的 sponge 结构完全相同（1600-bit 状态、24 轮置换、1600-bit 容量），
// 唯一差异是 domain separation 的填充字节：
//
//	Keccak-256（原始提交版，以太坊使用）：pad10*1，末字节为 0x01
//	SHA3-256（NIST FIPS 202）：pad10*1，末字节为 0x06
//
// 填充不同 → sponge 输出完全不同 → 所有派生地址全错，
// 而且是【静默错误】：不会 panic，不会报错，只是算出的地址不对。
// 这是 Ethereum 生态最经典的 bug 来源之一（历史上 Python 生态的
// sha3 与 pysha3 混用事故即属此类）。
//
// go-ethereum v1.17 内部同样使用 keccak.NewLegacyKeccak256()
// （见 crypto/keccak.go），语义与此完全一致。
//
// # 变参形式
//
// 签名接受多个切片以便一次喂入多段数据（go-ethereum 的 Keccak256 也是
// 同样的可变参数风格）。当前调用点均只传单个切片。
//
// # 与 go-ethereum 的关系
//
// crypto.Keccak256 在小输入（<= keccakCacheMaxInput）时会走缓存，
// 且内部用 sync.Pool 复用 hasher。本包为了语义透明不复用这些优化，
// 每次新建 hasher —— 在配置校验这类低频路径上，开销无关紧要。
func keccak256(data ...[]byte) []byte {
	h := sha3.NewLegacyKeccak256()
	for _, d := range data {
		h.Write(d)
	}
	return h.Sum(nil)
}

// uncompressedPubKey 返回 65 字节的未压缩公钥：[0x04 || X(32 bytes) || Y(32 bytes)]。
//
// # SEC1 未压缩点格式
//
//	+--------+--------+--------+
//	|  0x04  |   X    |   Y    |    共 1 + 32 + 32 = 65 字节
//	+--------+--------+--------+
//
// 0x04 是 SEC1 §2.3.3 定义的"未压缩点"前缀标识。
// 压缩形式改用 0x02 / 0x03 前缀（由 Y 的奇偶性决定），共 33 字节。
//
// # 为什么必须用定长补零的编码
//
// big.Int.Bytes() 返回【最短大端表示】，会丢掉前导零字节。
// 例如公钥 X 的实际数值若为 0x00A3...（只有 31 字节有效），
// Bytes() 返回 31 字节而 FillBytes(dst) 会补齐到 32 字节。
// 若用 Bytes()，切片长度将与预期不符，X/Y 错位 → 地址全错。
// SEC1 的坐标编码要求定长 32 字节。
//
// # 为什么用 crypto.FromECDSAPub 而不是手写 FillBytes
//
// Go 1.26 起 ecdsa.PublicKey.X / Y 已被标记为弃用（SA1019）：
// 直接读写原始坐标可能产生非法密钥，且 big.Int 的方法不适合
// 操作密码学数值 —— 推荐改用 ecdsa.PublicKey.Bytes 等标准入口。
//
// crypto.FromECDSAPub 正是 SEC1 未压缩格式的序列化入口，
// 返回 [0x04 || X(32B) || Y(32B)] 共 65 字节，
// 且内部用定长补零，与本包原先手写 FillBytes 的结果【逐字节相同】
// （已用随机私钥逐位比对验证）。
//
// # size 的计算
//
// (BitSize+7)/8 = (256+7)/8 = 32，是通用的"位数→字节数向上取整"写法，
// 换用其他曲线同样正确。
func uncompressedPubKey(pub *ecdsa.PublicKey) []byte {
	// geth 的 FromECDSAPub 返回 SEC1 未压缩格式, 已是定长补零的 65 字节。
	return crypto.FromECDSAPub(pub)
}

// publicKeyToAddress 推导地址：
//
//	未压缩公钥（65 字节 0x04||X||Y）→ 去掉 0x04 前缀 → Keccak256 → 取末 20 字节
//
// 关键点：Keccak 的输入是 64 字节的 X||Y（去掉 0x04 之后），
// 而不是 32 字节的压缩公钥 X（压缩形式只有 33 字节，去前缀后是 X）。
// 两者哈希输入完全不同，算出来的地址也完全不同。
//
// 注意不要重复截断：crypto.PubkeyToAddress 内部同样只取 pubBytes[1:]，
// 喂给它的是 65 字节未压缩公钥；若误喂 33 字节压缩公钥就会算错。
//
// # 完整公式
//
//	address = Keccak256(X || Y)[12:32]
//
// Keccak 输出 32 字节，取【后 20 字节】（丢掉前 12 字节）。
// CREATE2 的地址派生（keccak256(0xff ++ sender ++ salt ++ initCode)[12:]）
// 采用完全相同的截断方式。
//
// # 哈希输入的三个常见错误
//
//	输入                              结果
//	64B  X||Y                        ✅ 标准地址（正确）
//	65B  0x04||X||Y（未去前缀）       ❌ 多了前缀字节
//	32B  X（压缩公钥去前缀）           ❌ 少了 Y
//
// 三者哈希输入完全不同，算出的地址也完全不同。
//
// # 公钥从哪来
//
// 本函数不自己做椭圆曲线标量乘。crypto.ToECDSA 内部在构造
// ecdsa.PrivateKey 时就已把公钥坐标填入 priv.PublicKey.X / Y，
// 因此这里只需读取结果。
func publicKeyToAddress(pub *ecdsa.PublicKey) []byte {
	uncompressed := uncompressedPubKey(pub)
	sum := keccak256(uncompressed[1:])
	return sum[len(sum)-AddressLength:]
}

// toChecksumAddress 计算 20 字节地址的 EIP-55 校验和形式（带 "0x" 前缀）。
//
// 算法：先取地址的小写十六进制串（不含 0x，长度 40），
// 对该 ASCII 串做 Keccak-256，然后按字符位序取哈希的每个半字节：
// 第 i 个字符对应哈希的第 i 个半字节，半字节值 >= 8 时该字符大写，否则小写。
// 十六进制中的数字字符不受影响。
//
// # EIP-55 规范算法
//
//	addr = "0x" + lowercase_hex(address_bytes)      // 42 字符
//	hash = keccak256(addr_without_0x)                // 对 40 个 ASCII 字符哈希
//	for i in 0..39:
//	    nibble = hash[i/2] 的第 (i%2) 个半字节
//	    if nibble >= 8 and addr[i] in 'a'..'f':
//	        addr[i] = uppercase(addr[i])
//
// 【关键】哈希的输入是【字符串】而不是解码后的 20 字节。
// 这是 EIP-55 最常被实现错的地方 —— 哈希 20 字节原始地址会导致结果全错。
//
// # 半字节索引的推导
//
// 哈希输出 32 字节 = 64 个半字节（nibble），地址 40 个字符每字符消耗 1 个：
//
//	字符 i  →  字节索引 i/2
//	         i 偶 → 取高 4 位（>> 4）
//	         i 奇 → 取低 4 位（& 0x0f）
//
// 哈希的 32 字节中只有前 20 字节（40 个 nibble）被用到，后 12 字节丢弃。
//
// # 与 go-ethereum 的对比
//
// go-ethereum 的 common.Address.checksumHex() 与本实现完全同构，
// 只是索引偏移不同（它在带 "0x" 的 buf 上做 i-2，本包在无前缀串上做 i）。
// 两处细节差异：
//
//	geth:  hashByte > 7        本包: nibble >= 8        （等价）
//	geth:  buf[i] > '9'        本包: c >= 'a' && c <= 'f'（语义等价但更严谨）
//
// geth 的 buf[i] > '9' 依赖 buf 只含 0-9a-f（由 hex.Encode 生成故成立）；
// 本包用显式范围判断，不依赖该隐含前提。
//
// # 大小写转换的算术
//
// c - 'a' + 'A' 即 c - 32（ASCII 'a'=0x61=97，'A'=0x41=65），
// 等价于 geth 的 buf[i] -= 32。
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

// ChecksumEIP55 校验地址并返回其 EIP-55 校验和形式。
//
// 返回值 ok 为 false 的情形：
//   - 缺少 "0x" 前缀；
//   - 去掉前缀后不是 40 个字符；
//   - 含非十六进制字符；
//   - 地址含大小写混排，但与按 EIP-55 重新计算出的校验和不一致。
//
// 全小写地址视为"未提供校验和"，是合法的输入，会被规范化为校验和形式。
// 全大写地址按 EIP-55 严格解释不被接受：它既不是全小写，也不等于计算出的校验和。
// （这比 go-ethereum 的 common.IsHexAddress 更严格 —— 后者只查 hex 合法性，
// 完全不看校验和。两者不要混用。）
//
// # 三分支判定
//
//	输入形态                        EIP-55 严格解释        本包行为
//	与校验和完全一致                合法                  ✅ 接受，原样返回
//	全小写                          无校验和形式          ✅ 接受，规范化
//	全大写                          不合法                ❌ 拒绝
//	大小写混排但错                  非法（校验和不符）    ❌ 拒绝
//
// 全大写被拒是因为它既不满足"全小写"，也不等于按 EIP-55 算出的校验和。
//
// # 幂等性
//
// ChecksumEIP55(ChecksumEIP55(x)) == ChecksumEIP55(x)。
// 因为第一分支返回的就是重新计算的规范形式。
//
// # 与 common.IsHexAddress 的实测差异
//
// go-ethereum 的 common.IsHexAddress 只做长度 + hex 合法性检查，
// 完全不看校验和。实测对一个被篡改单个字母大小写的合法地址：
//
//	tampered=0x2C7536E3605D9C16a7a3D7b1898e529396a65c23
//	    geth.IsHexAddress = true      本包 = false
//
// 这正是本包存在的核心理由：若调用方能控制配置里的地址字符串，
// 改一个字母的大小写就能骗过 geth 的检查，而用户看到的地址与实际地址不同 ——
// 在跨链、多签、白名单场景这是真实风险。
//
// # 前缀大小写
//
// 输入接受 "0x" 与 "0X" 两种前缀，但输出【永远】是 "0x"
// （toChecksumAddress 中硬编码 append(out, '0', 'x')）。
// 因此 "0X5aAeb..." 会被规范化为 "0x5aAeb..."。
//
// # 规范化而非报错
//
// 全小写输入被视为"用户没提供校验和"而非错误 —— 实用主义与严格性的平衡点。
// geth dev 模式返回的账户地址就是全小写，下游 config.Load() 又要求校验和格式，
// 因此 tools/addr 提供了两者之间的转换。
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
		// 已经是合法的校验和形式。
		return expected, true
	case body == strings.ToLower(body):
		// 全小写：合法的无校验和形式。
		return expected, true
	default:
		return "", false
	}
}

// parsePrivateKey 解析十六进制私钥（允许带 "0x"/"0X" 前缀）。
//
// # 三层校验
//
//	层  检查                        拦截的错误输入
//	1   长度 = 64 个 hex 字符        截断、超长、空
//	2   hex.Decode 成功             非 hex 字符、奇数长度
//	3   crypto.ToECDSA 成功         d = 0、d >= N
//
// # 第 3 层为什么不可省
//
// 全零私钥 0000...0000 能通过前两层（长度对、hex 合法），
// 但它是【无效私钥】：标量乘结果为无穷远点，没有对应公钥。
// 同理 d >= N 虽然 mod N 之后仍有对应曲线点，但私钥表示不唯一，会造成密钥混淆。
//
// crypto.ToECDSA 的 strict 模式同时要求 8*len(d) == 256，
// 即严格的 32 字节；且它除了校验范围，还会完成公钥推导
// （把公钥坐标填入 priv.PublicKey.X / Y），
// 因此调用方拿到 *ecdsa.PrivateKey 后即可直接使用其 PublicKey。
//
// # 错误包装
//
// 全部使用 %w 包装哨兵错误，调用方可以 errors.Is(err, ErrInvalidPrivateKey)
// 精确匹配，同时保留细节文本（Go 1.13+ 标准做法）。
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
	// crypto.ToECDSA 会校验 0 < d < N，即私钥必须落在 secp256k1 曲线阶范围内。
	pk, err := crypto.ToECDSA(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPrivateKey, err)
	}
	return pk, nil
}

// GetAddressFromPrivateKey 从十六进制私钥派生地址，返回 EIP-55 校验和形式。
//
// 完整链路：私钥 → 公钥 → Keccak → 截断 → EIP-55 校验和形式。
func GetAddressFromPrivateKey(privateKey string) (string, error) {
	pk, err := parsePrivateKey(privateKey)
	if err != nil {
		return "", err
	}
	return toChecksumAddress(publicKeyToAddress(&pk.PublicKey)), nil
}

// GetAddressFromPrivateKeyFile 从文件读取十六进制私钥并派生地址，返回 EIP-55 校验和形式。
//
// # 文件格式说明（易误解点）
//
// 使用 go-ethereum 的 crypto.LoadECDSA，它读取的是【纯 hex 文本文件】
// —— 64 个 ASCII 十六进制字符，且文件尾部不允许有多余内容。
// 它【不】支持 geth v3 Keystore JSON（那种格式要用 keystore.DecryptKey 配合口令解密）。
//
// # 与 parsePrivateKey 的分工
//
// 本函数不做长度/hex 前置校验，直接交给 LoadECDSA；
// 差异在于 LoadECDSA 额外检查"文件必须恰好 64 个字符且后面没有杂内容"，
// 而 parsePrivateKey 允许可选的 0x 前缀（但那也意味着 LoadECDSA 不接受该前缀）。
//
// 两者最终汇流到同一条核心管线：publicKeyToAddress → toChecksumAddress。
func GetAddressFromPrivateKeyFile(privateKeyFile string) (string, error) {
	pk, err := crypto.LoadECDSA(privateKeyFile)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPrivateKey, err)
	}
	return toChecksumAddress(publicKeyToAddress(&pk.PublicKey)), nil
}
