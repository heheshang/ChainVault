// 本文件是 T6.4 查询 API 的读模型：按条件 + 游标（keyset）分页查询 transfers。
//
// # 为什么分页用 keyset 而不是 OFFSET
//
// OFFSET n 的代价不是「跳过 n 行」，而是「读出 n 行再丢掉」：
//
//	SELECT ... ORDER BY ts DESC LIMIT 50 OFFSET 1000000
//
// 执行器必须先按索引顺序走完 100 万行才能拿到第 100 万零 1 行，
// 页码越深越慢，最后变成全表扫描。而且它还有一个正确性问题：
// 两次请求之间插入的新转账会把所有行往后挤，翻页时同一行出现两次、
// 或者某一行被直接跳过。
//
// keyset（seek）分页把「位置」变成「上一页最后一行的排序键」：
//
//	WHERE (ts, tx_hash, log_index) < ($1, $2, $3)
//	ORDER BY ts DESC, tx_hash DESC, log_index DESC LIMIT 50
//
// 它是一次索引 range scan，代价与页码无关，且不受并发插入影响
// （新行的时间戳更大，落在已经翻过的区域之外）。
//
// # 为什么排序键要带上主键
//
// ts 不唯一：同一区块的所有转账时间戳完全相同。只比 ts 会丢行
// （同一时间戳里排在后面的行永远进不了下一页）。
// (ts, tx_hash, log_index) 是全序的，游标才有「不重不漏」可言。
package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
)

// TransferKey 是一行转账的排序键（= 游标内容）。
//
// 字段顺序与 ORDER BY 完全一致：TS 倒序优先，TS 相同再比 TxHash，最后 LogIndex。
type TransferKey struct {
	TS       time.Time
	TxHash   string
	LogIndex int32
}

// TransferFilter 是一次 transfers 查询的条件。
//
// 零值字段表示不过滤；区块范围用指针区分「没传」与「传了 0」
// （创世块附近的转账确实可能落在 0 号块里）。
type TransferFilter struct {
	// Address 匹配 from_addr 或 to_addr（已规范化的小写地址）。
	Address chain.Address
	// FromBlock / ToBlock 是区块区间（含端点）；nil 表示不限。
	FromBlock *uint64
	ToBlock   *uint64
	// MinValue 是最小金额（最小单位整数）；nil 表示不限。
	MinValue *big.Int
	// Before 是上一页最后一行；nil 表示第一页。
	Before *TransferKey
	// Limit 是本页最多返回的行数，必须 > 0。
	Limit int
}

// TransferRow 是查询返回的一行转账（读模型）。
//
// Value 保留最小单位大整数：金额是 uint256 量级，
// 任何浮点或 int64 表示都会在某一刻溢出/丢精度。
type TransferRow struct {
	TxHash      string
	LogIndex    int32
	BlockNumber uint64
	From        chain.Address
	To          chain.Address
	Token       chain.Address
	Value       *big.Int
	TS          time.Time
}

// ErrInvalidLimit 表示查询没有给出合法页大小。
var ErrInvalidLimit = errors.New("store: query limit must be positive")

// transferColumns 是读模型用到的列。value 以 text 取出再解析成 big.Int：
// numeric(78,0) 远超 int64，pgx 的 numeric 编解码路径不值得在这里赌。
const transferColumns = `tx_hash, log_index, block_number, from_addr, to_addr, token, value::text, ts`

// QueryTransfers 按条件 + keyset 游标查询一页转账，按时间倒序。
//
// 所有用户输入都走位置参数（$n），SQL 文本由固定片段拼接而成，
// 不存在把字符串插进 SQL 的路径。这也是「地址不校验 → SQL 注入」
// 那道坑在存储层的防线；入口层的格式校验负责给出 400，而不是 500。
func (s *Store) QueryTransfers(ctx context.Context, f TransferFilter) ([]TransferRow, error) {
	q, args, err := buildTransferQuery(f)
	if err != nil {
		return nil, err
	}

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store: query transfers: %w", err)
	}
	defer rows.Close()

	out := make([]TransferRow, 0, f.Limit)
	for rows.Next() {
		var (
			r     TransferRow
			block int64
			value string
			from  string
			to    string
			token string
		)
		if err := rows.Scan(&r.TxHash, &r.LogIndex, &block,
			&from, &to, &token, &value, &r.TS); err != nil {
			return nil, fmt.Errorf("store: scan transfer: %w", err)
		}
		r.BlockNumber = uint64(block)
		r.From = chain.NormalizeAddress(from)
		r.To = chain.NormalizeAddress(to)
		r.Token = chain.NormalizeAddress(token)
		v, ok := new(big.Int).SetString(value, 10)
		if !ok {
			return nil, fmt.Errorf("store: transfer %s/%d has non-numeric value %q",
				r.TxHash, r.LogIndex, value)
		}
		r.Value = v
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate transfers: %w", err)
	}
	return out, nil
}

// buildTransferQuery 把过滤条件编译成参数化 SQL。
//
// 单独成函数有两个理由：
//   - 集成测试可以对同一条 SQL 跑 EXPLAIN，验证「按地址 + 时间范围」确实走索引，
//     而不是在测试里复制一份 SQL 文本（复制的那份迟早和实现漂移）。
//   - 不需要数据库就能断言「用户字符串永远进不了 SQL 文本」。
func buildTransferQuery(f TransferFilter) (string, []any, error) {
	if f.Limit <= 0 {
		return "", nil, ErrInvalidLimit
	}
	if f.FromBlock != nil && f.ToBlock != nil && *f.FromBlock > *f.ToBlock {
		return "", nil, fmt.Errorf("store: block range %d..%d is inverted", *f.FromBlock, *f.ToBlock)
	}

	var (
		where []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if a := f.Address.Normalized(); a != "" {
		p := arg(string(a))
		where = append(where, fmt.Sprintf("(from_addr = %s OR to_addr = %s)", p, p))
	}
	if f.FromBlock != nil {
		where = append(where, "block_number >= "+arg(int64(*f.FromBlock)))
	}
	if f.ToBlock != nil {
		where = append(where, "block_number <= "+arg(int64(*f.ToBlock)))
	}
	if f.MinValue != nil {
		where = append(where, "value >= "+arg(f.MinValue.String())+"::numeric")
	}
	if f.Before != nil {
		where = append(where, fmt.Sprintf("(ts, tx_hash, log_index) < (%s, %s, %s)",
			arg(f.Before.TS), arg(f.Before.TxHash), arg(f.Before.LogIndex)))
	}

	q := "SELECT " + transferColumns + " FROM transfers"
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	q += " ORDER BY ts DESC, tx_hash DESC, log_index DESC LIMIT " + arg(f.Limit)
	return q, args, nil
}

// IndexStats 是索引器的对外状态快照（供 API 的 /meta 端点使用）。
type IndexStats struct {
	// IndexedBlock 是已入库的最高区块（blocks 的最大高度）。
	IndexedBlock uint64
	// ScannedBlock / ConfirmedBlock 是两个游标；HasCursor=false 时为零值。
	ScannedBlock   uint64
	ConfirmedBlock uint64
	HasCursor      bool
	// CursorUpdatedAt 是游标最后一次推进的时间（零值 = 没有游标）。
	CursorUpdatedAt time.Time
	// LatestTransferTS 是库里最新一笔转账的时间（零值 = 没有转账）。
	LatestTransferTS time.Time
}

// LoadIndexStats 读取索引进度快照。
//
// 只用一条 SQL：三个子查询各自走索引（max 都是索引末端读取），
// 合在一起省掉两次往返。/meta 是给「界面该显示什么」用的，
// 不是热路径，但也没有理由拆成三次查询。
func (s *Store) LoadIndexStats(ctx context.Context, shard string) (IndexStats, error) {
	if shard == "" {
		shard = DefaultShard
	}
	const q = `SELECT
	             COALESCE((SELECT max(number) FROM blocks), 0),
	             COALESCE((SELECT max(ts) FROM transfers), 'epoch'::timestamptz),
	             COALESCE((SELECT scanned_block FROM scan_cursor WHERE shard = $1), -1),
	             COALESCE((SELECT confirmed_block FROM scan_cursor WHERE shard = $1), -1),
	             COALESCE((SELECT updated_at FROM scan_cursor WHERE shard = $1), 'epoch'::timestamptz)`
	var (
		head      int64
		latestTS  time.Time
		scanned   int64
		confirmed int64
		updatedAt time.Time
	)
	if err := s.pool.QueryRow(ctx, q, shard).
		Scan(&head, &latestTS, &scanned, &confirmed, &updatedAt); err != nil {
		return IndexStats{}, fmt.Errorf("store: load index stats: %w", err)
	}

	st := IndexStats{
		IndexedBlock:     uint64(head),
		LatestTransferTS: latestTS,
	}
	if scanned >= 0 {
		st.HasCursor = true
		st.ScannedBlock = uint64(scanned)
		st.ConfirmedBlock = uint64(confirmed)
		st.CursorUpdatedAt = updatedAt
	}
	return st, nil
}
