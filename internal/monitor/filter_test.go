package monitor

import (
	"errors"
	"math/big"
	"testing"
)

// ============================================================
// 测试辅助：写死的常量
// ============================================================

// 阈值：100000 个 6 位精度的代币（USDT 口径）。
//
// 换算：100000 * 10^6 = 100000000000
//
// 这个数【写死】在测试里，不在运行时计算 ——
// 因为「测试用同样的公式算出期望值」会让换算错误无法被发现：
// 公式写错时，测试和实现会一起错，测试照样通过。
//
// 校验：100000 * 10^6 = 100,000,000,000（十一位，1 后面 11 个 0）。
const (
	// thresholdTokens 是阈值的「人类可读」形式：100000 个代币。
	thresholdTokens = "100000"

	// thresholdRaw 是对应的最小单位整数：100000 * 10^6 = 100000000000。
	thresholdRaw = "100000000000"

	// decimals 是该代币的精度（USDT = 6）。
	decimals = 6
)

// mustBig 把十进制字符串解析成 *big.Int，解析失败直接 panic。
//
// 测试里用 panic 而不是 t.Fatal 是为了让常量可以在包级 var 里初始化。
func mustBig(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		panic("monitor test: invalid integer literal: " + s)
	}
	return v
}

// ============================================================
// IsLargeTransfer：表驱动测试
// ============================================================

func TestIsLargeTransfer(t *testing.T) {
	// 阈值：100000 * 10^6 = 100000000000（最小单位整数）
	threshold := mustBig(thresholdRaw)

	tests := []struct {
		name      string
		value     *big.Int
		threshold *big.Int
		want      bool
	}{
		{
			// 用例 1：刚好达阈值 → true
			//
			// 「达到阈值」包含等于。写成 value > threshold 会漏报这一笔，
			// 而漏报在大额监控里是最贵的错误。
			name:      "刚好达阈值",
			value:     mustBig("100000000000"),
			threshold: threshold,
			want:      true,
		},
		{
			// 用例 2：超阈值 → true
			name:      "超阈值",
			value:     mustBig("100000000001"),
			threshold: threshold,
			want:      true,
		},
		{
			// 用例 3：低于阈值 → false
			//
			// 用 100000000000 - 1（刚好差一个最小单位），
			// 这样能真正卡住边界而不是测一个"明显很小"的值。
			name:      "低于阈值",
			value:     mustBig("99999999999"),
			threshold: threshold,
			want:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IsLargeTransfer(tt.value, tt.threshold)
			if got != tt.want {
				t.Fatalf("IsLargeTransfer(%s, %s) = %v, want %v",
					tt.value, tt.threshold, got, tt.want)
			}
		})
	}
}

// TestIsLargeTransfer_ThresholdConstant 单独锁死阈值常量的换算。
//
// 100000 * 10^6 必须等于 100000000000。
// 这个断言存在的意义：如果有人改了阈值常量却忘了同步写死的期望值，
// 这里会立刻失败，而不是让后面所有边界用例都基于错误的阈值。
func TestIsLargeTransfer_ThresholdConstant(t *testing.T) {
	// 期望值写死：100000000000
	want := mustBig("100000000000")

	got, err := ThresholdFromTokens(mustBig(thresholdTokens), decimals)
	if err != nil {
		t.Fatalf("ThresholdFromTokens: unexpected error: %v", err)
	}
	if got.Cmp(want) != 0 {
		t.Fatalf("ThresholdFromTokens(100000, 6) = %s, want %s", got, want)
	}

	// 直接验算一遍：100000 * 1000000 = 100000000000
	product := new(big.Int).Mul(mustBig("100000"), mustBig("1000000"))
	if product.Cmp(want) != 0 {
		t.Fatalf("100000 * 1000000 = %s, want %s", product, want)
	}
}

// TestIsLargeTransfer_NilSemantics 覆盖 nil 的两种语义。
//
// nil 阈值 = 不设门槛（不是阈值为 0）。
// nil 金额 = 未知（不判定为大额）。
//
// 这两条如果搞混，后果是「配置漏填阈值 → 阈值为 0 → 所有转账都告警」。
func TestIsLargeTransfer_NilSemantics(t *testing.T) {
	tests := []struct {
		name      string
		value     *big.Int
		threshold *big.Int
		want      bool
	}{
		{
			name:      "nil 阈值 + 任意金额 → 放行",
			value:     mustBig("1"),
			threshold: nil,
			want:      true,
		},
		{
			name:      "nil 阈值 + nil 金额 → 放行",
			value:     nil,
			threshold: nil,
			want:      true,
		},
		{
			name:      "nil 金额 + 有阈值 → 不放行（金额未知）",
			value:     nil,
			threshold: mustBig(thresholdRaw),
			want:      false,
		},
		{
			name:      "阈值为 0 + 金额 0 → 放行（0 达到阈值 0）",
			value:     mustBig("0"),
			threshold: mustBig("0"),
			want:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsLargeTransfer(tt.value, tt.threshold); got != tt.want {
				t.Fatalf("IsLargeTransfer(%v, %v) = %v, want %v",
					tt.value, tt.threshold, got, tt.want)
			}
		})
	}
}

// TestIsLargeTransfer_LargeValues 验证大额不因精度丢失而误判。
//
// 用 10^18 级别的金额（1 ETH）：float64 在这里已经丢精度，
// 用 float64 比较会把 1e18 与 1e18-1 判成相等。
func TestIsLargeTransfer_LargeValues(t *testing.T) {
	oneEther := mustBig("1000000000000000000") // 10^18
	threshold := mustBig("1000000000000000000")

	if !IsLargeTransfer(oneEther, threshold) {
		t.Fatal("10^18 恰好达阈值，应当放行")
	}

	below := new(big.Int).Sub(oneEther, big.NewInt(1))
	if IsLargeTransfer(below, threshold) {
		t.Fatal("10^18 - 1 低于阈值，不应放行")
	}
}

// ============================================================
// ValidateThreshold
// ============================================================

func TestValidateThreshold(t *testing.T) {
	tests := []struct {
		name      string
		threshold *big.Int
		wantErr   bool
	}{
		{name: "nil 阈值合法", threshold: nil, wantErr: false},
		{name: "0 合法", threshold: mustBig("0"), wantErr: false},
		{name: "正数合法", threshold: mustBig(thresholdRaw), wantErr: false},
		{name: "负数非法", threshold: mustBig("-1"), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateThreshold(tt.threshold)
			if tt.wantErr {
				if err == nil {
					t.Fatal("期望报错，实际为 nil")
				}
				if !errors.Is(err, ErrInvalidThreshold) {
					t.Fatalf("期望 ErrInvalidThreshold，实际为 %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("期望无错，实际为 %v", err)
			}
		})
	}
}

// ============================================================
// ThresholdFromTokens
// ============================================================

func TestThresholdFromTokens(t *testing.T) {
	tests := []struct {
		name      string
		amount    *big.Int
		decimals  uint8
		want      string
		wantErr   bool
		wantErrIs error
	}{
		{
			// 核心换算：100000 * 10^6 = 100000000000
			name:     "100000 个 6 位精度代币",
			amount:   mustBig("100000"),
			decimals: 6,
			want:     "100000000000",
		},
		{
			name:     "1 个 18 位精度代币",
			amount:   mustBig("1"),
			decimals: 18,
			want:     "1000000000000000000",
		},
		{
			name:     "0 个代币",
			amount:   mustBig("0"),
			decimals: 6,
			want:     "0",
		},
		{
			name:     "nil 金额非法",
			amount:   nil,
			decimals: 6,
			wantErr:  true,
		},
		{
			name:     "负数金额非法",
			amount:   mustBig("-1"),
			decimals: 6,
			wantErr:  true,
		},
		{
			name:      "精度超限非法",
			amount:    mustBig("1"),
			decimals:  200,
			wantErr:   true,
			wantErrIs: ErrInvalidDecimals,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ThresholdFromTokens(tt.amount, tt.decimals)
			if tt.wantErr {
				if err == nil {
					t.Fatal("期望报错，实际为 nil")
				}
				if tt.wantErrIs != nil && !errors.Is(err, tt.wantErrIs) {
					t.Fatalf("期望 %v，实际为 %v", tt.wantErrIs, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("期望无错，实际为 %v", err)
			}
			if got.String() != tt.want {
				t.Fatalf("ThresholdFromTokens = %s, want %s", got, tt.want)
			}
		})
	}
}

// ============================================================
// Filter
// ============================================================

func TestFilter(t *testing.T) {
	threshold := mustBig(thresholdRaw)

	f, err := NewFilter(threshold)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	tests := []struct {
		name  string
		value *big.Int
		want  bool
	}{
		{name: "刚好达阈值", value: mustBig("100000000000"), want: true},
		{name: "超阈值", value: mustBig("100000000001"), want: true},
		{name: "低于阈值", value: mustBig("99999999999"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := f.Accept(tt.value); got != tt.want {
				t.Fatalf("Accept(%s) = %v, want %v", tt.value, got, tt.want)
			}
		})
	}
}

func TestNewFilter_RejectsNegativeThreshold(t *testing.T) {
	if _, err := NewFilter(mustBig("-1")); err == nil {
		t.Fatal("负阈值应当被拒绝")
	} else if !errors.Is(err, ErrInvalidThreshold) {
		t.Fatalf("期望 ErrInvalidThreshold，实际为 %v", err)
	}
}

func TestNewFilter_NilThreshold(t *testing.T) {
	f, err := NewFilter(nil)
	if err != nil {
		t.Fatalf("NewFilter(nil): %v", err)
	}
	if !f.Accept(mustBig("1")) {
		t.Fatal("nil 阈值应当放行所有金额")
	}
	if f.Threshold() != nil {
		t.Fatal("nil 阈值的 Threshold() 应当为 nil")
	}
}

// TestFilter_ThresholdIsCopy 确认 Threshold() 返回的是副本，
// 调用方修改它不会影响过滤器自身。
func TestFilter_ThresholdIsCopy(t *testing.T) {
	f, err := NewFilter(mustBig("100"))
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	got := f.Threshold()
	got.SetInt64(1)
	if f.Threshold().Cmp(mustBig("100")) != 0 {
		t.Fatal("修改返回的阈值副本不应影响过滤器")
	}
}
