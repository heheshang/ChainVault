// Package eth 提供以太坊链访问的实现层（蓝图 T3.2）。
//
// # 这个包站在哪一层
//
// internal/chain 是【用例层】：定义业务语义的领域类型与窄接口 Client，
// 不引任何链 SDK。internal/chain/eth 是【实现层】：真正去链上读数据。
//
// 依赖方向：eth → chain（只为了复用领域类型 Address / Hash），
// 用例层永远不依赖 eth。将来加第二条链（internal/chain/cosmos），
// 用例层一行不改。
//
// # 为什么不用 go-ethereum 的 ethclient，而是直接打 JSON-RPC
//
// ethclient.BalanceAt 的签名是 BalanceAt(ctx, addr, blockNumber *big.Int)，
// 其中 **nil 表示"最新"**。这正是教程 7.2 反复警告的坑：
//
//	查 A 的余额（nil）→ 落在区块 100
//	查 B 的余额（nil）→ 落在区块 101（链在这中间又前进了一个块）
//	→ 拼出来的"资产快照"在时间点上是裂开的
//
// 本包的 API 一律用 **uint64 块高**，没有 nil 可传：
// 想读"最新"，必须显式调用 LatestSnapshot(ctx) 先把块高固定下来，
// 然后把这个具体块高传进后续每一次查询。
//
// 另一个原因是错误语义：链上「查不到这个历史状态」和「节点挂了」
// 是两件完全不同的事，前者需要换归档节点，后者可以退避重试。
// 走 internal/rpc 的错误翻译链（apperr.Translate）才能拿到这种分型；
// ethclient 返回的是原始 error，语义要在每个调用点重新猜一遍。
//
// # 协议边界
//
// 本包是全仓库唯一直接拼 JSON-RPC 方法名的地方（internal/rpc 之下）。
// 方法名（eth_getBalance 等）只出现在本文件；用例层只看到业务动词。
//
// # 归档节点
//
// 读历史状态（余额 / code / nonce）要求节点【保留】了那个区块的状态。
// 普通全节点会把老状态裁剪掉（pruned），此时节点会返回
// "missing trie node" 之类的错误 —— 本包把它翻译成
// apperr.ErrStateUnavailable，调用方据此判断"需要换归档节点"，
// 而不是无脑重试（重试一万次也是同样结果）。
package eth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/common/hexutil"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/evm"
)

// ============================================================
// 错误
// ============================================================

var (
	// ErrInvalidAddress 表示地址不是合法的以太坊地址。
	ErrInvalidAddress = errors.New("eth: invalid address")

	// ErrInvalidHash 表示交易哈希不是合法的 32 字节十六进制串。
	ErrInvalidHash = errors.New("eth: invalid transaction hash")

	// ErrTransactionNotFound 表示按哈希查不到交易。
	//
	// 与 apperr.ErrTransactionNotFound 是两回事：前者是本包的哨兵错误，
	// 后者是领域分型。本包返回领域分型（apperr.ErrTransactionNotFound），
	// 因为上层按领域分型判错，不需要知道实现层的哨兵。
	//
	// 查不到交易的三种可能：交易从未发出 / 还在 mempool 未上链
	// （该用 PendingNonceAt 判断）/ 节点没同步到那个区块。
	ErrTransactionNotFound = apperr.ErrTransactionNotFound
)

// ============================================================
// RPC 调用抽象
// ============================================================

// Caller 是本包依赖的最小 JSON-RPC 能力。
//
// 由 internal/rpc.Client 实现（带两级限流、退避重试、错误翻译）。
// 抽成接口是为了让测试能注入一个会记录调用参数的 fake ——
// "同一快照读 3 个地址必须落在同一块高"这条验收正是靠它断言的。
//
// 注意：Call 的 params 必须是可直接 JSON 序列化的值
// （字符串、[]any 等），不要传 *big.Int 之类。
type Caller interface {
	// Call 发起一次 JSON-RPC 调用，返回原始 result。
	Call(ctx context.Context, method string, params ...any) (json.RawMessage, error)
}

// ============================================================
// Reader
// ============================================================

// Reader 是链上状态读取器。
//
// 只读。它不缓存任何状态：块高由调用方通过 Snapshot 显式固定。
type Reader struct {
	caller Caller

	// batch 是批量调用能力。批量查询（BalancesAt 批量版）需要它；
	// 只有单次调用能力时批量接口会返回明确错误，而不是退化成逐个调用
	// —— 静默退化会让人以为性能优化生效了。
	batch BatchCaller

	// batchSizeVal 是当前批次大小（0 = 用默认值 DefaultBatchSize）。
	// 用 atomic.Int64 是因为批次大小允许运行期调整。
	batchSizeVal atomic.Int64
}

// NewReader 创建 Reader。caller 为 nil 时后续调用会返回错误而不是 panic。
func NewReader(caller Caller) *Reader {
	return &Reader{caller: caller}
}

// NewBatchReader 创建具备批量能力的 Reader。
//
// batch 为 nil 时批量接口返回错误；caller 为 nil 时单次调用返回错误。
func NewBatchReader(caller Caller, batch BatchCaller) *Reader {
	r := NewReader(caller)
	r.batch = batch
	return r
}

// WithBatch 挂上批量能力，返回自身以便链式调用。
func (r *Reader) WithBatch(batch BatchCaller) *Reader {
	r.batch = batch
	return r
}

// Head 返回当前链的最新区块高度。
//
// 这是 chain.Client.Head 的同义方法（保留 Head 以便将来实现该接口）。
//
// 坑：Head 返回后链还会继续前进。所以拿到 Head 之后必须把它当作
// 具体块高传下去，不能在下一次查询时又变成"最新"。
func (r *Reader) Head(ctx context.Context) (uint64, error) {
	return r.BlockNumber(ctx)
}

// BlockNumber 返回当前链的最新区块高度（eth_blockNumber）。
func (r *Reader) BlockNumber(ctx context.Context) (uint64, error) {
	raw, err := r.call(ctx, "eth_blockNumber")
	if err != nil {
		return 0, apperr.Wrap(err, "eth: block number")
	}
	var n hexutil.Uint64
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, apperr.Wrap(err, "eth: decode block number")
	}
	return uint64(n), nil
}

// BalanceAt 返回地址在【指定块高】上的余额（最小单位整数）。
//
// block 必须显式给出。本包没有"最新余额"这个概念 —— 要最新就
// 先 Snapshot(ctx) 再用 snapshot.BalanceAt。
//
// 注意：读较老的块需要归档节点；普通全节点会返回
// apperr.ErrStateUnavailable。
func (r *Reader) BalanceAt(ctx context.Context, addr chain.Address, block uint64) (*big.Int, error) {
	a, err := normalizeAddress(addr)
	if err != nil {
		return nil, err
	}
	raw, err := r.call(ctx, "eth_getBalance", a, encodeBlock(block))
	if err != nil {
		return nil, apperr.Wrap(err, "eth: balance at")
	}
	var v hexutil.Big
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, apperr.Wrap(err, "eth: decode balance")
	}
	bal := v.ToInt()
	if bal == nil {
		bal = new(big.Int)
	}
	return bal, nil
}

// CodeAt 返回地址在【指定块高】上的合约代码。
//
// 读不存在的合约地址返回【空 code 与 nil 错误】，不是错误 ——
// "这里没有合约"是一个正常的查询结果，不是失败。
// 判断"是不是合约"由调用方看 len(code) == 0。
//
// 注意：合约可能在某个块部署、在另一个块 selfdestruct。
// 用最新块判断"是不是合约"、用历史块判断"当时是不是合约"，
// 结论可以完全不同 —— 所以这里强制显式块高。
func (r *Reader) CodeAt(ctx context.Context, addr chain.Address, block uint64) ([]byte, error) {
	a, err := normalizeAddress(addr)
	if err != nil {
		return nil, err
	}
	raw, err := r.call(ctx, "eth_getCode", a, encodeBlock(block))
	if err != nil {
		return nil, apperr.Wrap(err, "eth: code at")
	}
	var code hexutil.Bytes
	if err := json.Unmarshal(raw, &code); err != nil {
		return nil, apperr.Wrap(err, "eth: decode code")
	}
	return []byte(code), nil
}

// NonceAt 返回地址在【指定块高】上的 nonce（已确认交易的计数）。
//
// 与 PendingNonceAt 的区别：NonceAt 是"这个块为止发过几笔"，
// 适合做历史快照；PendingNonceAt 是"下一笔该用几"，包含 mempool。
func (r *Reader) NonceAt(ctx context.Context, addr chain.Address, block uint64) (uint64, error) {
	a, err := normalizeAddress(addr)
	if err != nil {
		return 0, err
	}
	raw, err := r.call(ctx, "eth_getTransactionCount", a, encodeBlock(block))
	if err != nil {
		return 0, apperr.Wrap(err, "eth: nonce at")
	}
	var n hexutil.Uint64
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, apperr.Wrap(err, "eth: decode nonce")
	}
	return uint64(n), nil
}

// PendingNonceAt 返回地址在【pending】状态下的 nonce。
//
// 这是本包唯一不带块号的方法 —— "pending" 本身就是链的待处理状态，
// 它没有对应的区块高度，语义上无法固定。
//
// 因此：需要时间点一致的数据（资产快照、审计取证）时用
// NonceAt(ctx, addr, block)；只有"给下一笔交易算 nonce"这种
// 本来就要看 mempool 的场景才用 PendingNonceAt。
//
// 坑：同一笔交易替换（replacement）会让 pending nonce 与已上链 nonce
// 不一致，判断"某笔交易是不是已经上链"不能只看 pending nonce。
func (r *Reader) PendingNonceAt(ctx context.Context, addr chain.Address) (uint64, error) {
	a, err := normalizeAddress(addr)
	if err != nil {
		return 0, err
	}
	raw, err := r.call(ctx, "eth_getTransactionCount", a, pendingTag)
	if err != nil {
		return 0, apperr.Wrap(err, "eth: pending nonce at")
	}
	var n hexutil.Uint64
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, apperr.Wrap(err, "eth: decode pending nonce")
	}
	return uint64(n), nil
}

// TransactionByHash 按哈希查询交易。
//
// 查不到时返回 apperr.ErrTransactionNotFound（不是 nil, nil）。
//
// 与其它方法不同，本方法【没有块号参数】：eth_getTransactionByHash
// 本身就是按哈希定位，链自己知道这笔交易在哪个块。
// "交易尚未上链"时节点返回 null 且不带区块号 —— 这时 Block 为 0，
// Pending 为 true。
func (r *Reader) TransactionByHash(ctx context.Context, hash chain.Hash) (*Transaction, error) {
	h, err := normalizeHash(hash)
	if err != nil {
		return nil, err
	}
	raw, err := r.call(ctx, "eth_getTransactionByHash", h)
	if err != nil {
		return nil, apperr.Wrap(err, "eth: transaction by hash")
	}
	return decodeTransaction(raw)
}

// ============================================================
// 快照
// ============================================================

// Snapshot 是一个【时间点固定】的只读视图。
//
// 它持有创建时确定的块高，之后所有查询都强制使用这个块高。
// 这就是"一次调用内固定同一个块号"的落地形式：
//
//	snap, _ := reader.LatestSnapshot(ctx)
//	b1, _ := snap.BalanceAt(ctx, addrA)
//	b2, _ := snap.BalanceAt(ctx, addrB)
//	b3, _ := snap.BalanceAt(ctx, addrC)
//	→ 三次查询一定落在同一个区块，数据时间点一致
//
// Snapshot 是不可变的：想看更新的状态就再取一个新快照。
type Snapshot struct {
	// Block 是本快照固定的区块高度。
	Block uint64

	reader *Reader
}

// LatestSnapshot 取当前最新高度，生成一个固定在该高度上的快照。
//
// 这是本包唯一的"要最新"入口。它显式存在，就是为了替代
// "传 nil 让节点自己决定" 这种写法 —— 后者会让一组查询落在不同区块。
//
// 坑：拿到快照后链会继续前进。快照里的数据会越来越"旧"，
// 但【一致】。要一致就别怕旧，要新鲜就重新取快照。
func (r *Reader) LatestSnapshot(ctx context.Context) (*Snapshot, error) {
	block, err := r.BlockNumber(ctx)
	if err != nil {
		return nil, err
	}
	return &Snapshot{Block: block, reader: r}, nil
}

// SnapshotAt 在【指定块高】上生成快照。
//
// 用于历史取证：把一组查询钉在某个已经过去的块上。
// 该块的状态需要归档节点保留，否则会返回 apperr.ErrStateUnavailable。
func (r *Reader) SnapshotAt(block uint64) *Snapshot {
	return &Snapshot{Block: block, reader: r}
}

// Height 返回快照固定的块高。
func (s *Snapshot) Height() uint64 { return s.Block }

// BalanceAt 返回地址在本快照块高上的余额。
func (s *Snapshot) BalanceAt(ctx context.Context, addr chain.Address) (*big.Int, error) {
	return s.reader.BalanceAt(ctx, addr, s.Block)
}

// CodeAt 返回地址在本快照块高上的合约代码。
func (s *Snapshot) CodeAt(ctx context.Context, addr chain.Address) ([]byte, error) {
	return s.reader.CodeAt(ctx, addr, s.Block)
}

// NonceAt 返回地址在本快照块高上的 nonce。
func (s *Snapshot) NonceAt(ctx context.Context, addr chain.Address) (uint64, error) {
	return s.reader.NonceAt(ctx, addr, s.Block)
}

// BalancesAt 读取多个地址在本快照块高上的余额。
//
// 全部查询都钉在同一个块高上，因此结果构成一个自洽的资产快照。
//
// 有批量能力时（Reader 挂了 BatchCaller）走批量：延迟不再随地址数线性增长。
// 没有批量能力时退化为顺序调用 —— 这不是静默的"优化"，而是明确的能力差异：
// 顺序调用只需要单次调用能力，测试与降级场景都能用。
//
// 坑：批量不是越大越好，会撞响应体上限；且批量元素的错误是【逐元素】的，
// 不逐个检查就会把失败当成"余额 0"。详见 batch.go。
func (s *Snapshot) BalancesAt(ctx context.Context, addrs []chain.Address) (map[chain.Address]*big.Int, error) {
	if s.reader != nil && s.reader.batch != nil {
		return s.reader.BalancesAt(ctx, addrs, s.Block)
	}
	out := make(map[chain.Address]*big.Int, len(addrs))
	for _, a := range addrs {
		bal, err := s.BalanceAt(ctx, a)
		if err != nil {
			return nil, apperr.Wrap(err, fmt.Sprintf("eth: snapshot balance at %s", a))
		}
		out[a] = bal
	}
	return out, nil
}

// ============================================================
// 内部辅助
// ============================================================

// pendingTag 是 JSON-RPC 的 pending 标签。
//
// 它是本包唯一允许出现的"非具体块高"参数，且只出现在
// PendingNonceAt 里（pending 没有块高可言）。
const pendingTag = "pending"

// encodeBlock 把块高编码成 JSON-RPC 的十六进制数量字符串。
//
// 用 hexutil.EncodeUint64 而不是十进制：JSON-RPC 规范要求数量用
// 十六进制 quantity（"0x1a"），十进制会被部分节点拒绝。
//
// 块高 0 是合法的（创世块），不做特殊处理。
func encodeBlock(block uint64) string {
	return hexutil.EncodeUint64(block)
}

// call 是所有 RPC 调用的唯一出口。
//
// 出错时在这里做一次领域翻译：调用方（internal/rpc.Client）通常已经
// 翻译过，但 Caller 是接口，测试里注入的 fake 可能直接返回原始错误。
// 翻译一次而不是每次，是为了让"调用方已翻译"和"调用方没翻译"
// 两种情况得到同样的领域语义。
//
// 已翻译过的错误（apperr.KindOf 能识别）原样保留 —— 二次翻译会把
// KindNodeUnavailable 降级成 KindUnknown，因为翻译只认错误文本。
func (r *Reader) call(ctx context.Context, method string, params ...any) (json.RawMessage, error) {
	if r.caller == nil {
		return nil, errors.New("eth: reader has no rpc caller")
	}
	raw, err := r.caller.Call(ctx, method, params...)
	if err != nil {
		return nil, translate(err)
	}
	return raw, nil
}

// translate 把原始错误翻译成领域错误（幂等：已翻译的原样返回）。
func translate(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := apperr.KindOf(err); ok {
		return err
	}
	return apperr.Translate(err)
}

// normalizeAddress 把业务地址规范化并校验合法性。
//
// 校验放在这一层而不是入口层，是因为"地址格式非法"是链访问层的
// 硬边界：把一个非法地址发给节点，节点的报错五花八门，
// 反而更难定位。
//
// # 为什么先走快速路径（T9.2 优化）
//
// evm.ChecksumEIP55 是一条完整路径：hex 解码 → Keccak-256 → 逐字符
// 重排大小写 → 与输入比对。而本函数对【每个地址】都要调用一次
// （批量查询 100 个地址 = 100 次 Keccak），绝大多数输入却本来就是
// 合法的（调用方刚校验过、或来自节点返回）。
//
// 快速路径只做两件常数级的事：长度必须是 42、字符必须全是 hex。
// 全小写地址（最常见的内部形态）通过它之后就是合法的，无需 Keccak。
// 大小写混排的地址仍走完整校验 —— 只有那里才有"校验和不对"的可能。
//
// 这不是"跳过校验"：全大写会被完整路径拒绝，混合大小写也必须匹配。
// 省掉的只是"对必然正确的输入重复计算哈希"。
func normalizeAddress(addr chain.Address) (string, error) {
	s := addr.Normalized().String()
	if s == "" {
		return "", fmt.Errorf("%w: empty address", ErrInvalidAddress)
	}
	if isLowerHexAddress(s) {
		return s, nil
	}
	if _, ok := evm.ChecksumEIP55(s); !ok {
		return "", fmt.Errorf("%w: %s", ErrInvalidAddress, s)
	}
	return s, nil
}

// isLowerHexAddress 报告 s 是否是 "0x" + 40 个小写十六进制字符。
//
// 全小写是 EIP-55 承认的"无校验和"合法形式（见 evm.ChecksumEIP55 注释），
// 所以通过它就是合法地址。全大写【不】在此列：EIP-55 严格解释拒绝它。
func isLowerHexAddress(s string) bool {
	if len(s) != evm.HexAddressLength {
		return false
	}
	if s[0] != '0' || s[1] != 'x' {
		return false
	}
	for i := 2; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// normalizeHash 把交易哈希规范化并校验长度。
//
// 必须恰好 32 字节：链上按哈希定位用的是完整哈希，
// 截断的哈希节点根本认不出来，放行只会得到一个误导性的"查不到"。
func normalizeHash(hash chain.Hash) (string, error) {
	s := string(hash.Normalized())
	if s == "" {
		return "", fmt.Errorf("%w: empty hash", ErrInvalidHash)
	}
	raw, err := hexutil.Decode(s)
	if err != nil {
		return "", fmt.Errorf("%w: %s", ErrInvalidHash, s)
	}
	if len(raw) != 32 {
		return "", fmt.Errorf("%w: hash must be 32 bytes, got %d", ErrInvalidHash, len(raw))
	}
	return s, nil
}

// SendRawTransaction 通过 eth_sendRawTransaction 广播已签名交易，返回交易哈希。
//
// raw 必须是 "0x" 前缀的 RLP 编码交易。这里是写链路径：
// 错误语义（nonce too low / already known / insufficient funds）由
// apperr.Translate 翻译，调用方据此决定重试还是查池。
//
// 注意：返回 nil error 只代表节点接受了这笔交易（进池），
// 不代表已上链。确认要另走收据轮询（send.go 的 WaitReceipt）。
func (r *Reader) SendRawTransaction(ctx context.Context, raw string) (chain.Hash, error) {
	if raw == "" || (raw[:2] != "0x" && raw[:2] != "0X") {
		return "", errors.New("eth: raw transaction must be 0x-prefixed hex")
	}
	res, err := r.call(ctx, "eth_sendRawTransaction", raw)
	if err != nil {
		return "", err
	}
	var hash string
	if err := json.Unmarshal(res, &hash); err != nil {
		return "", fmt.Errorf("eth: decode tx hash: %w", err)
	}
	return chain.Hash(hash), nil
}

// EstimateGas 调用 eth_estimateGas，返回估算的 gas 上限。
//
// call 是交易调用对象（from/to/value/data）。节点报错（余额不足、
// 执行回退）会经 translate 变成领域错误，调用方据此拒绝出金而不是硬发。
func (r *Reader) EstimateGas(ctx context.Context, call map[string]any) (uint64, error) {
	raw, err := r.call(ctx, "eth_estimateGas", call)
	if err != nil {
		return 0, err
	}
	var n hexutil.Uint64
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, apperr.Wrap(err, "eth: decode estimate gas")
	}
	return uint64(n), nil
}
