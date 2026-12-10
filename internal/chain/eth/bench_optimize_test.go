// 本文件是 T9.2 优化前后的对照基准。
//
// 它刻意【不】包含 httptest 假节点：那部分耗时大半是测试服务器自己的
// 网络与 JSON 编码，会把被测代码的信号淹没（见 bench_test.go 的
// 同一批数据的 CPU profile：绝大部分样本落在 net/http 与调度器）。
//
// 这里只测两类可以独立测量的东西：
//
//	BenchmarkAddressValidate  地址规范化（每次批量查询、每条日志都要做）
//	BenchmarkDecodeBalance    余额响应解码（每个地址一次）
//
// 跑法：
//
//	go test -run '^$' -bench 'BenchmarkAddressValidate|BenchmarkDecodeBalance' -benchmem ./internal/chain/eth/
package eth

import (
	"encoding/json"
	"testing"

	"github.com/ethereum/go-ethereum/common/hexutil"

	"github.com/kiven/chain/vault/internal/chain"
)

// benchValidAddrs 生成 n 个「已经是 EIP-55 校验和形式」的合法地址。
//
// 用真实形态而不是随意字符串：optimizeAddressValidation 的快速拒绝路径
// 对全小写/全大写有不同处理，基准必须覆盖最常见的输入（校验和形式）。
func benchValidAddrs(n int) []chain.Address {
	out := make([]chain.Address, 0, n)
	for i := 0; i < n; i++ {
		// 先造小写地址，再由 normalizeAddress 规范成校验和形式。
		out = append(out, chain.NormalizeAddress(hexAddr(i+1)))
	}
	return out
}

// hexAddr 生成 i 的 40 位十六进制地址（小写）。
func hexAddr(i int) string {
	const hexdigits = "0123456789abcdef"
	var b [42]byte
	b[0], b[1] = '0', 'x'
	for k := 41; k >= 2; k-- {
		b[k] = hexdigits[i%16]
		i /= 16
	}
	return string(b[:])
}

// BenchmarkAddressValidate 测地址校验。
//
// 优化前：normalizeAddress 对每个地址都调用 ChecksumEIP45 的完整路径，
// 即 hex 解码 + Keccak + 逐字符大小写重排，即使地址本来就是合法的。
func BenchmarkAddressValidate(b *testing.B) {
	addrs := benchValidAddrs(100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, a := range addrs {
			if _, err := normalizeAddress(a); err != nil {
				b.Fatalf("normalizeAddress(%s): %v", a, err)
			}
		}
	}
}

// BenchmarkAddressValidateInvalid 测非法地址（快速拒绝路径）。
func BenchmarkAddressValidateInvalid(b *testing.B) {
	bad := []chain.Address{
		chain.NormalizeAddress("0xnothex"),
		chain.NormalizeAddress("0x1234"),
		chain.NormalizeAddress(""),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, a := range bad {
			if _, err := normalizeAddress(a); err == nil {
				b.Fatalf("normalizeAddress(%s) should fail", a)
			}
		}
	}
}

// BenchmarkDecodeBalance 测「一批余额响应 → map[Address]*big.Int」的解码。
//
// raw 是一段固定的批量响应文本，模拟节点真实返回的 hexutil 数量编码。
func BenchmarkDecodeBalance(b *testing.B) {
	const n = 100
	raws := make([]json.RawMessage, 0, n)
	for i := 0; i < n; i++ {
		raws = append(raws, json.RawMessage(`"0xde0b6b3a7640000"`))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, raw := range raws {
			var v hexutil.Big
			if err := json.Unmarshal(raw, &v); err != nil {
				b.Fatal(err)
			}
			if v.ToInt() == nil {
				b.Fatal("nil balance")
			}
		}
	}
}
