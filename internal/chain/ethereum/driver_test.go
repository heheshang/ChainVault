// 本文件是 T8.1 的验收测试，两部分：
//
//  1. 抽象成立：ChainDriver 的签名里没有 go-ethereum 类型，
//     业务层（monitor / indexer / cmd）的 import 里也没有 go-ethereum
//     （后者的静态检查见 cmd/monitor 的测试）。
//  2. 加一条"假的第二条链"：只写一个实现，业务层代码不改就能跑通。
package ethereum

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/chain/eth"
)

// fakeCaller 是最小 RPC 桩：记录调用并按方法返回预置结果。
type fakeCaller struct {
	calls   []string
	results map[string]json.RawMessage
	errs    map[string]error
}

func (f *fakeCaller) Call(_ context.Context, method string, _ ...any) (json.RawMessage, error) {
	f.calls = append(f.calls, method)
	if err, ok := f.errs[method]; ok {
		return nil, err
	}
	if v, ok := f.results[method]; ok {
		return v, nil
	}
	return json.RawMessage(`"0x0"`), nil
}

// TestDriverImplementsChainDriver 编译期 + 运行期确认实现满足接口。
func TestDriverImplementsChainDriver(t *testing.T) {
	var d chain.ChainDriver = &Driver{}
	if d.Name() != "ethereum" {
		t.Fatalf("Name = %q", d.Name())
	}
}

// TestChainDriverSignatureHasNoSDKTypes 是「抽象是否成立」的硬指标：
// 接口方法的参数和返回值里不允许出现 go-ethereum 包的类型。
func TestChainDriverSignatureHasNoSDKTypes(t *testing.T) {
	typ := reflect.TypeOf((*chain.ChainDriver)(nil)).Elem()
	for i := 0; i < typ.NumMethod(); i++ {
		m := typ.Method(i)
		check := func(what string, rt reflect.Type) {
			if rt == nil {
				return
			}
			for rt.Kind() == reflect.Pointer || rt.Kind() == reflect.Slice || rt.Kind() == reflect.Chan {
				rt = rt.Elem()
			}
			pkg := rt.PkgPath()
			if strings.Contains(pkg, "go-ethereum") {
				t.Fatalf("%s.%s leaks SDK type %s.%s", typ.Name(), m.Name, pkg, rt.Name())
			}
		}
		for j := 0; j < m.Type.NumIn(); j++ {
			check("in", m.Type.In(j))
		}
		for j := 0; j < m.Type.NumOut(); j++ {
			check("out", m.Type.Out(j))
		}
	}
}

// TestGetBlock 验证 Driver.GetBlock 真的把高度传下去了。
func TestGetBlock(t *testing.T) {
	fake := &fakeCaller{results: map[string]json.RawMessage{
		"eth_getBlockByNumber": json.RawMessage(`{
			"number": "0x2a", "hash": "0x` + strings.Repeat("ab", 32) + `",
			"parentHash": "0x` + strings.Repeat("cd", 32) + `", "timestamp": "0x65a00000"
		}`),
	}}
	d := &Driver{Reader: eth.NewReader(fake)}
	b, err := d.GetBlock(context.Background(), 42)
	if err != nil {
		t.Fatalf("GetBlock: %v", err)
	}
	if b.Number != 42 {
		t.Fatalf("block number = %d", b.Number)
	}
	if len(fake.calls) != 1 || fake.calls[0] != "eth_getBlockByNumber" {
		t.Fatalf("calls = %v", fake.calls)
	}
}

// TestSendTx 验证已签名字节被作为 0x hex 发给 eth_sendRawTransaction。
func TestSendTx(t *testing.T) {
	const hash = "0x" + "11" + "22222222222222222222222222222222222222222222222222222222222222"
	fake := &fakeCaller{results: map[string]json.RawMessage{
		"eth_sendRawTransaction": json.RawMessage(`"` + hash + `"`),
	}}
	d := &Driver{Reader: eth.NewReader(fake)}
	got, err := d.SendTx(context.Background(), []byte{0x01, 0x02, 0xff})
	if err != nil {
		t.Fatalf("SendTx: %v", err)
	}
	if got.Normalized() != chain.Hash(hash) {
		t.Fatalf("hash = %s, want %s", got, hash)
	}
	if len(fake.calls) != 1 || fake.calls[0] != "eth_sendRawTransaction" {
		t.Fatalf("calls = %v", fake.calls)
	}
}

// TestSendTxErrors 覆盖空交易与节点错误。
func TestSendTxErrors(t *testing.T) {
	d := &Driver{Reader: eth.NewReader(&fakeCaller{})}
	if _, err := d.SendTx(context.Background(), nil); err == nil {
		t.Fatal("empty tx should fail")
	}

	boom := errors.New("nonce too low")
	fake := &fakeCaller{errs: map[string]error{"eth_sendRawTransaction": boom}}
	d = &Driver{Reader: eth.NewReader(fake)}
	if _, err := d.SendTx(context.Background(), []byte{0x01}); err == nil {
		t.Fatal("node error should propagate")
	}
}

// TestHealth 验证链头可读即健康，错误会向上传递。
func TestHealth(t *testing.T) {
	d := &Driver{Reader: eth.NewReader(&fakeCaller{})}
	if err := d.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	boom := &fakeCaller{errs: map[string]error{"eth_blockNumber": errors.New("down")}}
	d = &Driver{Reader: eth.NewReader(boom)}
	if err := d.Health(context.Background()); err == nil {
		t.Fatal("unhealthy node should return error")
	}
}

// TestMissingConfiguration 覆盖装配不完整时的错误。
func TestMissingConfiguration(t *testing.T) {
	d := &Driver{}
	if _, err := d.GetBlock(context.Background(), 1); err == nil {
		t.Fatal("nil reader should fail")
	}
	if _, err := d.SubscribeTransfers(context.Background(), chain.TransferFilter{}); err == nil {
		t.Fatal("nil subscriber should fail")
	}
	if err := d.Health(context.Background()); err == nil {
		t.Fatal("nil reader health should fail")
	}
}
