// 本文件是 T6.4 查询 API 的单元测试（零外部依赖）。
//
// 用内存里的 TransferQuerier 代替 PostgreSQL：这里要验证的是
// 「参数校验 / 游标编解码 / 分页协议」这些与数据库无关的语义。
// 真库上的分页正确性与索引计划在 api_integration_test.go。
package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/store"
)

// fakeRows 是按时间倒序排好的固定数据集（10 行，时间戳相同的有两组）。
func fakeRows() []store.TransferRow {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := make([]store.TransferRow, 0, 10)
	for i := 0; i < 10; i++ {
		// 两块一组，同组时间戳相同：专门覆盖「ts 不唯一」的分页边界。
		ts := base.Add(time.Duration(9-i/2) * time.Minute)
		rows = append(rows, store.TransferRow{
			TxHash:      fmt.Sprintf("0x%064x", i+1),
			LogIndex:    int32(i % 2),
			BlockNumber: uint64(100 + i),
			From:        chain.NormalizeAddress("0xaaaa000000000000000000000000000000000001"),
			To:          chain.NormalizeAddress("0xbbbb000000000000000000000000000000000002"),
			Token:       chain.NormalizeAddress("0xcccc000000000000000000000000000000000003"),
			Value:       big.NewInt(int64(1000 + i)),
			TS:          ts,
		})
	}
	// 保证排序键全序且与 sort 结果一致。
	sort.Slice(rows, func(i, j int) bool { return keyLess(rows[i], rows[j]) })
	return rows
}

func keyLess(a, b store.TransferRow) bool {
	if !a.TS.Equal(b.TS) {
		return a.TS.After(b.TS)
	}
	if a.TxHash != b.TxHash {
		return a.TxHash > b.TxHash
	}
	return a.LogIndex > b.LogIndex
}

// fakeQuerier 在内存里实现 keyset 分页，语义与 store.QueryTransfers 相同。
type fakeQuerier struct {
	rows []store.TransferRow
	// lastFilter 记录最后一次查询条件，供参数透传的断言。
	lastFilter store.TransferFilter
}

func (f *fakeQuerier) QueryTransfers(_ context.Context, flt store.TransferFilter) ([]store.TransferRow, error) {
	f.lastFilter = flt
	out := make([]store.TransferRow, 0, flt.Limit)
	for _, r := range f.rows {
		if flt.Address != "" && r.From != flt.Address && r.To != flt.Address {
			continue
		}
		if flt.FromBlock != nil && r.BlockNumber < *flt.FromBlock {
			continue
		}
		if flt.ToBlock != nil && r.BlockNumber > *flt.ToBlock {
			continue
		}
		if flt.MinValue != nil && r.Value.Cmp(flt.MinValue) < 0 {
			continue
		}
		if flt.Before != nil {
			cur := store.TransferKey{TS: r.TS, TxHash: r.TxHash, LogIndex: r.LogIndex}
			if !keyBefore(cur, *flt.Before) {
				continue
			}
		}
		out = append(out, r)
		if len(out) == flt.Limit {
			break
		}
	}
	return out, nil
}

// keyBefore 判断 k 是否严格排在 before 之后（倒序里的「更小」）。
func keyBefore(k, before store.TransferKey) bool {
	if !k.TS.Equal(before.TS) {
		return k.TS.Before(before.TS)
	}
	if k.TxHash != before.TxHash {
		return k.TxHash < before.TxHash
	}
	return k.LogIndex < before.LogIndex
}

func newTestServer(t *testing.T, q TransferQuerier) http.Handler {
	t.Helper()
	s, err := New(Config{Transfers: q})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s.Handler()
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// ============================================================
// 验收：非法参数 → 400 + 明确原因
// ============================================================

func TestBadParams(t *testing.T) {
	h := newTestServer(t, &fakeQuerier{rows: fakeRows()})

	tests := []struct {
		name  string
		query string
		param string // 期望错误里点名的参数
	}{
		{"limit 超上限", "?limit=201", "limit"},
		{"limit 为零", "?limit=0", "limit"},
		{"limit 为负", "?limit=-1", "limit"},
		{"limit 非数字", "?limit=abc", "limit"},
		{"地址长度不对", "?address=0x1234", "address"},
		{"地址含非 hex", "?address=0xZZ562b71999873db5b286df957af199ec94617f7", "address"},
		{"地址缺前缀", "?address=71562b71999873db5b286df957af199ec94617f7", "address"},
		{"from 非数字", "?from=abc", "from"},
		{"to 为负", "?to=-5", "to"},
		{"from 大于 to", "?from=10&to=9", "from"},
		{"min_value 非数字", "?min_value=1.5", "min_value"},
		{"min_value 为负", "?min_value=-1", "min_value"},
		{"游标不是 base64", "?cursor=abc!def", "cursor"},
		{"游标不是 JSON", "?cursor=" + url.QueryEscape(base64url("nope")), "cursor"},
		{"游标版本不支持", "?cursor=" + url.QueryEscape(base64url(`{"v":99,"ts":1,"tx":"0x1","li":0}`)), "cursor"},
		{"游标缺 tx", "?cursor=" + url.QueryEscape(base64url(`{"v":1,"ts":1,"tx":"","li":0}`)), "cursor"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := get(t, h, "/transfers"+tt.query)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body)
			}
			var body ErrorBody
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("响应不是 JSON: %v; body=%s", err, rec.Body)
			}
			if body.Param != tt.param {
				t.Fatalf("param = %q, want %q; body=%s", body.Param, tt.param, rec.Body)
			}
			// 「明确原因」：detail 不能是空的。
			if strings.TrimSpace(body.Detail) == "" {
				t.Fatal("detail 为空：错误原因没有说清楚")
			}
		})
	}
}

// base64url 编码游标载荷，供测试构造合法/非法游标。
func base64url(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

// ============================================================
// 验收：分页翻到底不重不漏
// ============================================================

// TestPaginationNoDuplicatesNoGaps 用 limit=3 翻完 10 行：
// 期望恰好 4 页、每行恰好出现一次、顺序与全量倒序一致。
func TestPaginationNoDuplicatesNoGaps(t *testing.T) {
	rows := fakeRows()
	h := newTestServer(t, &fakeQuerier{rows: rows})

	seen := map[string]int{}
	var order []string
	cursor := ""
	pages := 0
	for {
		path := "/transfers?limit=3"
		if cursor != "" {
			path += "&cursor=" + url.QueryEscape(cursor)
		}
		rec := get(t, h, path)
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d: status=%d body=%s", pages+1, rec.Code, rec.Body)
		}
		var resp TransfersResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		pages++
		for _, item := range resp.Items {
			id := fmt.Sprintf("%s/%d", item.TxHash, item.LogIndex)
			seen[id]++
			order = append(order, id)
		}
		if resp.NextCursor == "" {
			break
		}
		cursor = resp.NextCursor
		if pages > len(rows) {
			t.Fatal("分页没有终止（next_cursor 永远非空）")
		}
	}

	if pages != 4 { // 3+3+3+1
		t.Fatalf("pages = %d, want 4", pages)
	}
	if len(order) != len(rows) {
		t.Fatalf("总行数 = %d, want %d（丢行或多行）", len(order), len(rows))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("行 %s 出现了 %d 次", id, n)
		}
	}
	// 顺序必须与全量倒序一致。
	for i, r := range rows {
		want := fmt.Sprintf("%s/%d", r.TxHash, r.LogIndex)
		if order[i] != want {
			t.Fatalf("第 %d 行 = %s, want %s", i, order[i], want)
		}
	}
}

// TestPaginationLastPageHasNoCursor 验证恰好整页时不多返回一个空页。
func TestPaginationLastPageHasNoCursor(t *testing.T) {
	h := newTestServer(t, &fakeQuerier{rows: fakeRows()[:6]})

	rec := get(t, h, "/transfers?limit=3")
	var first TransfersResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &first); err != nil || first.NextCursor == "" {
		t.Fatalf("第一页应有下一页: err=%v body=%s", err, rec.Body)
	}
	rec = get(t, h, "/transfers?limit=3&cursor="+url.QueryEscape(first.NextCursor))
	var second TransfersResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &second); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(second.Items) != 3 {
		t.Fatalf("第二页 = %d 行, want 3", len(second.Items))
	}
	if second.NextCursor != "" {
		t.Fatalf("最后一页不应再有 next_cursor: %q", second.NextCursor)
	}
}

// TestFilterPassthrough 确认合法参数被解析成正确的存储层条件。
func TestFilterPassthrough(t *testing.T) {
	fq := &fakeQuerier{rows: fakeRows()}
	h := newTestServer(t, fq)

	addr := "0xAAAA000000000000000000000000000000000001"
	rec := get(t, h, "/transfers?address="+addr+"&from=100&to=105&min_value=1002&limit=2")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body)
	}

	f := fq.lastFilter
	if f.Address.String() != strings.ToLower(addr) {
		t.Fatalf("address = %q, want 规范化小写", f.Address)
	}
	if f.FromBlock == nil || *f.FromBlock != 100 || f.ToBlock == nil || *f.ToBlock != 105 {
		t.Fatalf("block range = %v..%v", f.FromBlock, f.ToBlock)
	}
	if f.MinValue == nil || f.MinValue.Cmp(big.NewInt(1002)) != 0 {
		t.Fatalf("min_value = %v", f.MinValue)
	}
	// 处理器会多取一行判断下一页。
	if f.Limit != 3 {
		t.Fatalf("limit = %d, want 3 (2 + 1 probe)", f.Limit)
	}
}

// TestEmptyParamsAreIgnored 验证 `?address=` 这类空值不被当成过滤条件。
func TestEmptyParamsAreIgnored(t *testing.T) {
	fq := &fakeQuerier{rows: fakeRows()}
	h := newTestServer(t, fq)
	if rec := get(t, h, "/transfers?address=&from=&to=&min_value=&cursor="); rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body)
	}
	if fq.lastFilter.Address != "" || fq.lastFilter.Before != nil {
		t.Fatalf("空值被当成了过滤条件: %+v", fq.lastFilter)
	}
}

// TestCursorRoundTrip 验证游标编解码是无损的。
func TestCursorRoundTrip(t *testing.T) {
	row := store.TransferRow{
		TxHash:   "0xabc",
		LogIndex: 7,
		TS:       time.Date(2026, 2, 3, 4, 5, 6, 789, time.UTC),
	}
	got, err := DecodeCursor(EncodeCursor(row))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !got.TS.Equal(row.TS) || got.TxHash != row.TxHash || got.LogIndex != row.LogIndex {
		t.Fatalf("round trip = %+v, want %+v", got, row)
	}
}

// TestValueIsString 验证金额以字符串输出（JSON 数字会丢 uint256 精度）。
func TestValueIsString(t *testing.T) {
	huge, _ := new(big.Int).SetString("115792089237316195423570985008687907853269984665640564039457584007913129639935", 10)
	q := &fakeQuerier{rows: []store.TransferRow{{
		TxHash: "0x1", Value: huge, TS: time.Now().UTC(),
	}}}
	rec := get(t, newTestServer(t, q), "/transfers")
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode: %v", err)
	}
	items := raw["items"].([]any)
	v := items[0].(map[string]any)["value"]
	s, ok := v.(string)
	if !ok {
		t.Fatalf("value 是 %T，必须是字符串", v)
	}
	if s != huge.String() {
		t.Fatalf("value = %s, want %s", s, huge)
	}
}

func TestNewRequiresQuerier(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("没有 TransferQuerier 应当报错")
	}
}

func TestHealthz(t *testing.T) {
	rec := get(t, newTestServer(t, &fakeQuerier{}), "/healthz")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
}
