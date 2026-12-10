// 本文件验证 buildTransferQuery 的 SQL 形状与参数化（零外部依赖）。
//
// # 为什么这条测试值得单独存在
//
// 「地址参数不做校验会变成 SQL 注入入口」是 T6.4 的坑。
// 入口层的格式校验只能挡住格式不对的输入；真正的防线是
// 「用户字符串永远只出现在参数里，不出现在 SQL 文本里」。
// 这条性质不需要数据库就能断言，而且必须在每次改 SQL 拼接时都跑一遍。
package store

import (
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
)

// TestBuildTransferQueryParameterized 把一段典型的注入载荷塞进每个字符串参数，
// 断言它只出现在 args 里、不出现在 SQL 文本里。
func TestBuildTransferQueryParameterized(t *testing.T) {
	const payload = `0x' OR 1=1; DROP TABLE transfers; --`
	from, to := uint64(1), uint64(2)
	q, args, err := buildTransferQuery(TransferFilter{
		Address:   chain.Address(payload),
		FromBlock: &from,
		ToBlock:   &to,
		MinValue:  big.NewInt(42),
		Before: &TransferKey{
			TS:       time.Unix(0, 1).UTC(),
			TxHash:   payload,
			LogIndex: 1,
		},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if strings.Contains(q, "DROP") || strings.Contains(q, payload) {
		t.Fatalf("用户输入出现在了 SQL 文本里: %s", q)
	}
	// 每个条件都必须是位置参数。
	for _, want := range []string{"from_addr = $1 OR to_addr = $1", "block_number >= $2",
		"block_number <= $3", "value >= $4::numeric", "(ts, tx_hash, log_index) < ($5, $6, $7)",
		"LIMIT $8"} {
		if !strings.Contains(q, want) {
			t.Fatalf("SQL 缺少 %q:\n%s", want, q)
		}
	}
	if len(args) != 8 {
		t.Fatalf("args = %d, want 8", len(args))
	}
	if got := args[5]; got != payload {
		t.Fatalf("args[5] = %v, want 注入载荷原样作为参数", got)
	}
}

// TestBuildTransferQueryShape 验证无过滤条件时的 SQL 形状。
func TestBuildTransferQueryShape(t *testing.T) {
	q, args, err := buildTransferQuery(TransferFilter{Limit: 50})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if strings.Contains(q, "WHERE") {
		t.Fatalf("无过滤条件不应有 WHERE: %s", q)
	}
	if !strings.HasSuffix(q, "ORDER BY ts DESC, tx_hash DESC, log_index DESC LIMIT $1") {
		t.Fatalf("排序/分页子句不对: %s", q)
	}
	if len(args) != 1 || args[0] != 50 {
		t.Fatalf("args = %v", args)
	}
}

// TestBuildTransferQueryRejectsBadInput 验证非法 limit 与倒置区间被拒绝。
func TestBuildTransferQueryRejectsBadInput(t *testing.T) {
	if _, _, err := buildTransferQuery(TransferFilter{Limit: 0}); err == nil {
		t.Fatal("limit=0 应当报错")
	}
	from, to := uint64(10), uint64(9)
	if _, _, err := buildTransferQuery(TransferFilter{FromBlock: &from, ToBlock: &to, Limit: 1}); err == nil {
		t.Fatal("from > to 应当报错")
	}
}
