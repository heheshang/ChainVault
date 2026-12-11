// Package metrics 是 ChainVault 的指标出口（蓝图 T9.1）。
//
// # 六个指标，每个对应一个运维动作
//
// 蓝图点名的是前四个，后两个是告警/节点链路的补充（缺了它们，
// 前四个报警时值班的人无法区分钟到底慢在哪）：
//
//	chainvault_broadcast_total{outcome}        广播次数          → 失败率升高时看节点/风控
//	chainvault_alert_latency_seconds          告警事件→投递延迟 → 超阈值说明派发链路堵了
//	chainvault_subscription_count             活跃订阅数        → 掉到 0 说明监听断了
//	chainvault_chain_height{shard}            最新入库高度      → 长时间不涨说明索引器卡住
//	chainvault_outbox_dispatch_total{result}  outbox 派发结果   → 区分「慢」还是「一直失败」
//	chainvault_rpc_requests_total{method,outcome} RPC 调用      → 429 是不是我们自己打多了
//
// 一个指标只在「它能让值班的人做一个动作」时才值得暴露。
// 永远为 0、或者变化了也没人知道该干什么的指标，只会稀释真正的信号
// （蓝图 T9.1 的自问：「一个指标如果不能对应一个运维动作，还值不值得暴露？」）。
//
// # 标签基数必须受控
//
// 绝不要把地址、交易哈希、错误文本原文做成标签：取值空间近乎无限，
// 每个不同的值都生成一条独立的时间序列，Prometheus 内存会被撑爆
// （经典的「基数爆炸」事故）。
//
// 所以本包只允许【枚举型】标签：
//
//	outcome = success | failed | permanent
//	result  = sent | retried | dead
//	method  = eth_getLogs 等白名单方法名（固定集合，不是用户输入）
//	shard   = 配置里的分片名（本来就只有几个）
//
// 需要区分「是哪个地址 / 哪笔交易」时，去看日志，不要看指标。
//
// # 桶要按真实分布调
//
// Histogram 用默认的指数桶（1ms 起跳）时，告警延迟这种「几百毫秒到几分钟」
// 的分布会全部落进最后几个桶，分位数被卡死。见 alertLatencyBuckets。
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Namespace 是所有指标名的前缀。
const Namespace = "chainvault"

// outcome / result 标签的取值。
const (
	OutcomeSuccess   = "success"
	OutcomeFailed    = "failed"
	OutcomePermanent = "permanent"

	OutboxSent    = "sent"
	OutboxRetried = "retried"
	OutboxDead    = "dead"
)

// alertLatencyBuckets 覆盖「毫秒级本地投递」到「分钟级重试后成功」。
var alertLatencyBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120}

// Metrics 是进程级指标集合。
//
// 所有方法与字段访问都对 nil 安全：不启用指标的调用方可以把
// *Metrics 留成 nil，不必到处判空。
type Metrics struct {
	BroadcastTotal      *prometheus.CounterVec
	AlertLatency        prometheus.Histogram
	SubscriptionCount   prometheus.Gauge
	ChainHeight         *prometheus.GaugeVec
	OutboxDispatchTotal *prometheus.CounterVec
	RPCRequestsTotal    *prometheus.CounterVec

	// gatherer 是 /metrics 的抓取来源。
	//
	// 单独保存它是为了让测试用独立注册表时，HTTP 出口也只含本测试的指标
	// （默认注册表里有 go_* / process_* 等运行时指标，断言会被它们淹没）。
	gatherer prometheus.Gatherer
}

// New 创建并注册指标到 reg（nil = prometheus.DefaultRegisterer）。
//
// 重复注册同名 collector 会返回 AlreadyRegisteredError 而不是 panic：
// 这时复用注册表里已有的那一个。这让「main 里建一次、测试里反复建」
// 都能工作，也避免测试之间共享计数器时断言失败。
func New(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	m := &Metrics{}
	if g, ok := reg.(prometheus.Gatherer); ok {
		m.gatherer = g
	} else {
		m.gatherer = prometheus.DefaultGatherer
	}
	m.BroadcastTotal = register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Name: "broadcast_total",
		Help: "交易广播次数，按结果分（success / failed / permanent）。",
	}, []string{"outcome"}))
	m.AlertLatency = register(reg, prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: Namespace, Name: "alert_latency_seconds",
		Help:    "告警从事件产生到投递结束的延迟（秒）。",
		Buckets: alertLatencyBuckets,
	}))
	m.SubscriptionCount = register(reg, prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: Namespace, Name: "subscription_count",
		Help: "当前活跃的链上订阅数。掉到 0 说明监听链路已断。",
	}))
	m.ChainHeight = register(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace, Name: "chain_height",
		Help: "各分片最新入库区块高度。长时间不涨说明索引器卡住。",
	}, []string{"shard"}))
	m.OutboxDispatchTotal = register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Name: "outbox_dispatch_total",
		Help: "outbox 派发结果（sent / retried / dead）。",
	}, []string{"result"}))
	m.RPCRequestsTotal = register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Name: "rpc_requests_total",
		Help: "JSON-RPC 调用次数，按方法与结果分。",
	}, []string{"method", "outcome"}))
	return m
}

// register 注册 collector；已注册时返回已有的那一个。
//
// 泛型让调用点不用为每种 collector 类型写一遍类型断言。
func register[T prometheus.Collector](reg prometheus.Registerer, c T) T {
	if err := reg.Register(c); err != nil {
		if are, ok := err.(prometheus.AlreadyRegisteredError); ok {
			if existing, ok := are.ExistingCollector.(T); ok {
				return existing
			}
		}
		panic(err)
	}
	return c
}

// RecordBroadcast 记录一次广播结果。
func (m *Metrics) RecordBroadcast(outcome string) {
	if m != nil && m.BroadcastTotal != nil {
		m.BroadcastTotal.WithLabelValues(outcome).Inc()
	}
}

// ObserveAlertLatency 记录一次告警延迟。
func (m *Metrics) ObserveAlertLatency(d time.Duration) {
	if m != nil && m.AlertLatency != nil && d >= 0 {
		m.AlertLatency.Observe(d.Seconds())
	}
}

// SetSubscriptionCount 设置活跃订阅数。
func (m *Metrics) SetSubscriptionCount(n int) {
	if m != nil && m.SubscriptionCount != nil {
		m.SubscriptionCount.Set(float64(n))
	}
}

// SetChainHeight 设置某分片的入库高度。
func (m *Metrics) SetChainHeight(shard string, h uint64) {
	if m != nil && m.ChainHeight != nil {
		m.ChainHeight.WithLabelValues(shard).Set(float64(h))
	}
}

// RecordOutbox 记录一次 outbox 派发结果（sent / retried / dead）。
func (m *Metrics) RecordOutbox(result string) {
	if m != nil && m.OutboxDispatchTotal != nil {
		m.OutboxDispatchTotal.WithLabelValues(result).Inc()
	}
}

// RecordRPC 记录一次 RPC 调用。
func (m *Metrics) RecordRPC(method, outcome string) {
	if m != nil && m.RPCRequestsTotal != nil {
		m.RPCRequestsTotal.WithLabelValues(method, outcome).Inc()
	}
}

// Handler 返回 /metrics 的 http.Handler。
//
// 用 promhttp.HandlerFor(m.gatherer) 而不是全局的 promhttp.Handler()：
// 前者绑定到创建 Metrics 时用的注册表，测试里用独立注册表时行为一致。
func (m *Metrics) Handler() http.Handler {
	if m == nil || m.gatherer == nil {
		return promhttp.Handler()
	}
	return promhttp.HandlerFor(m.gatherer, promhttp.HandlerOpts{})
}

// Register 把 /metrics 与 /healthz 挂到 mux 上。
//
// 管理接口只应监听 127.0.0.1（见 docs/security-checklist.md）：
// 指标里含有业务规模信息（链高度、订阅数），不该暴露到公网。
func (m *Metrics) Register(mux *http.ServeMux) {
	mux.Handle("GET /metrics", m.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
}
