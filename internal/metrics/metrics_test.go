// 本文件验证 T9.1 的四条验收：
//
//  1. /metrics 能看到指标，且随负载变化；
//  2. 告警延迟的 Histogram 能给出分位数（桶配置合理）；
//  3. 标签基数受控：指标名/标签里没有地址或交易哈希；
//  4. 重复创建不 panic（测试与 main 共享默认注册表）。
package metrics

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/expfmt"
)

// newTestMetrics 用独立注册表建指标，避免与其它测试共享计数器。
func newTestMetrics(t *testing.T) (*Metrics, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	return New(reg), reg
}

// TestBroadcastCounterIncrements 验证 broadcast_total 随调用变化。
func TestBroadcastCounterIncrements(t *testing.T) {
	m, _ := newTestMetrics(t)

	m.RecordBroadcast(OutcomeSuccess)
	m.RecordBroadcast(OutcomeSuccess)
	m.RecordBroadcast(OutcomeFailed)

	if got := testutil.ToFloat64(m.BroadcastTotal.WithLabelValues(OutcomeSuccess)); got != 2 {
		t.Fatalf("success = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.BroadcastTotal.WithLabelValues(OutcomeFailed)); got != 1 {
		t.Fatalf("failed = %v, want 1", got)
	}
}

// TestAlertLatencyHistogram 验证延迟落进正确的桶区间。
func TestAlertLatencyHistogram(t *testing.T) {
	m, _ := newTestMetrics(t)

	m.ObserveAlertLatency(120 * time.Millisecond) // 落在 0.25 桶
	m.ObserveAlertLatency(10 * time.Second)       // 落在 10 桶

	// 0.25 桶的累计计数应当至少是 1（120ms），10 桶的累计计数是 2。
	// 直接读桶需要 dto 类型；这里用 testutil 采集文本再断言，保持依赖最小。
	text := gatherText(t, m)
	for _, want := range []string{
		`chainvault_alert_latency_seconds_bucket{le="0.25"} 1`,
		`chainvault_alert_latency_seconds_count 2`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics text missing %q:\n%s", want, text)
		}
	}
}

// TestGaugesReflectState 验证 gauge 是「当前值」而不是累计值。
func TestGaugesReflectState(t *testing.T) {
	m, _ := newTestMetrics(t)

	m.SetSubscriptionCount(3)
	m.SetChainHeight("default", 100)
	if got := testutil.ToFloat64(m.SubscriptionCount); got != 3 {
		t.Fatalf("subscription_count = %v, want 3", got)
	}

	// 再一次 Set 必须覆盖，而不是累加。
	m.SetSubscriptionCount(1)
	m.SetChainHeight("default", 120)
	if got := testutil.ToFloat64(m.SubscriptionCount); got != 1 {
		t.Fatalf("subscription_count after set = %v, want 1 (gauge must overwrite)", got)
	}
	if got := testutil.ToFloat64(m.ChainHeight.WithLabelValues("default")); got != 120 {
		t.Fatalf("chain_height = %v, want 120", got)
	}
}

// TestNoHighCardinalityLabels 是「标签基数受控」的自动化检查。
//
// 往指标里塞一批看似地址/哈希的值是不可能的（API 只接受枚举型标签），
// 所以这里改为断言：指标文本里不出现 0x 开头的 40/64 位十六进制串。
// 这正是蓝图要求的 `grep` 验证，只不过写成了测试，能进 CI。
func TestNoHighCardinalityLabels(t *testing.T) {
	m, _ := newTestMetrics(t)

	// 用真实数据打一遍所有指标。
	m.RecordBroadcast(OutcomeSuccess)
	m.ObserveAlertLatency(time.Second)
	m.SetSubscriptionCount(2)
	m.SetChainHeight("default", 42)
	m.RecordOutbox(OutboxSent)
	m.RecordRPC("eth_getLogs", OutcomeSuccess)

	text := gatherText(t, m)
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		// 标签值里不允许出现地址/哈希形态。
		if strings.Contains(line, "0x") {
			t.Fatalf("metric line contains a hex identifier (cardinality risk): %s", line)
		}
	}
}

// TestMetricsEndpoint 验证 /metrics 通过 HTTP 暴露且可解析。
func TestMetricsEndpoint(t *testing.T) {
	m, _ := newTestMetrics(t)
	m.RecordBroadcast(OutcomeSuccess)

	mux := http.NewServeMux()
	m.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "chainvault_broadcast_total") {
		t.Fatalf("body missing broadcast_total:\n%s", body)
	}
	// 默认注册表的指标也会出现在同一个出口里（promhttp.Handler 的默认行为），
	// 这不影响本测试；关键是我们的指标确实可被抓取。

	// /healthz
	hresp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer func() { _ = hresp.Body.Close() }()
	if hresp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d", hresp.StatusCode)
	}
}

// TestDoubleNewDoesNotPanic 验证重复创建（共享注册表）时复用已有 collector。
func TestDoubleNewDoesNotPanic(t *testing.T) {
	reg := prometheus.NewRegistry()
	a := New(reg)
	b := New(reg)
	if a.BroadcastTotal != b.BroadcastTotal {
		t.Fatal("second New should reuse the already-registered collector")
	}
}

// TestNilMetricsSafe 验证 nil 接收者不 panic（不启用指标的调用方）。
func TestNilMetricsSafe(t *testing.T) {
	var m *Metrics
	m.RecordBroadcast(OutcomeSuccess)
	m.ObserveAlertLatency(time.Second)
	m.SetSubscriptionCount(1)
	m.SetChainHeight("default", 1)
	m.RecordOutbox(OutboxSent)
	m.RecordRPC("eth_blockNumber", OutcomeSuccess)
}

// gatherText 把指标渲染成 Prometheus 文本格式。
func gatherText(t *testing.T, m *Metrics) string {
	t.Helper()
	reg := prometheus.NewRegistry()
	// 注册的是同一批 collector（已注册在别处也没关系，新注册表是独立的）。
	reg.MustRegister(m.BroadcastTotal, m.AlertLatency, m.SubscriptionCount,
		m.ChainHeight, m.OutboxDispatchTotal, m.RPCRequestsTotal)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	// 用 expfmt 渲染成标准文本格式（与 /metrics 出口一致，标签按名字排序）。
	var buf bytes.Buffer
	enc := expfmt.NewEncoder(&buf, expfmt.NewFormat(expfmt.TypeTextPlain))
	for _, f := range families {
		if err := enc.Encode(f); err != nil {
			t.Fatalf("encode: %v", err)
		}
	}
	return buf.String()
}
