package evm_test

import (
	"strings"
	"testing"

	"github.com/kiven/chain/vault/internal/evm"
)

// 测试用私钥与地址对照（与 address_test.go 同源，由 cast 生成）。
const (
	testPrivateKey = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"
	testAddress    = "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23"
)

const testMessage = "ChainVault T1.2 sign & recover"

// TestSignRecoverAddress 覆盖验收的第一半：
// 对消息哈希签名 → 从签名恢复公钥 → 恢复出的地址 == 派生地址。
func TestSignRecoverAddress(t *testing.T) {
	sig, err := evm.Sign(testPrivateKey, testMessage)
	if err != nil {
		t.Fatalf("Sign error = %v", err)
	}

	// 签名长度必须是 65 字节（含 1 字节恢复码 V）。
	if len(sig) != 2+65*2 {
		t.Fatalf("signature length = %d, want %d", len(sig), 2+65*2)
	}
	if !strings.HasPrefix(sig, "0x") {
		t.Fatalf("signature %s missing 0x prefix", sig)
	}

	recovered, err := evm.RecoverAddress(sig, testMessage)
	if err != nil {
		t.Fatalf("RecoverAddress error = %v", err)
	}

	if recovered != testAddress {
		t.Fatalf("recovered address mismatch\n got: %s\nwant: %s", recovered, testAddress)
	}

	// 恢复出的地址必须同时等于由私钥直接派生的地址（两者走的是同一条链路）。
	derived, err := evm.GetAddressFromPrivateKey(testPrivateKey)
	if err != nil {
		t.Fatalf("GetAddressFromPrivateKey error = %v", err)
	}
	if recovered != derived {
		t.Fatalf("recovered %s != derived %s", recovered, derived)
	}
}

// TestVerifySignatureTamperedMessage 覆盖验收的第二半：
// 消息被改一个字节后，同一个签名不再对得上原地址。
func TestVerifySignatureTamperedMessage(t *testing.T) {
	sig, err := evm.Sign(testPrivateKey, testMessage)
	if err != nil {
		t.Fatalf("Sign error = %v", err)
	}

	// 篡改消息的每一个字节位置：改一个字节 → 校验必须失败。
	for i := 0; i < len(testMessage); i++ {
		tampered := tamperOneByte(testMessage, i)
		if tampered == testMessage {
			t.Fatalf("tampering at %d did not change the message", i)
		}

		ok, err := evm.VerifySignature(sig, tampered, testAddress)
		if err != nil {
			t.Fatalf("VerifySignature(tampered[%d]) error = %v", i, err)
		}
		if ok {
			t.Fatalf("VerifySignature(tampered[%d]) = true, want false (message: %q)", i, tampered)
		}
	}

	// 原消息必须仍然通过。
	ok, err := evm.VerifySignature(sig, testMessage, testAddress)
	if err != nil {
		t.Fatalf("VerifySignature(original) error = %v", err)
	}
	if !ok {
		t.Fatal("VerifySignature(original) = false, want true")
	}
}

// TestVerifySignatureWrongAddress 用【另一个地址】验签，必须失败。
func TestVerifySignatureWrongAddress(t *testing.T) {
	sig, err := evm.Sign(testPrivateKey, testMessage)
	if err != nil {
		t.Fatalf("Sign error = %v", err)
	}

	ok, err := evm.VerifySignature(sig, testMessage, "0xFFcf8FDEE72ac11b5c542428B35EEF5769C409f0")
	if err != nil {
		t.Fatalf("VerifySignature error = %v", err)
	}
	if ok {
		t.Fatal("VerifySignature with a foreign address = true, want false")
	}
}

// TestSignatureRecoveryIDIsZeroOrOne 锁定"V 是 0/1 而不是 27/28"这个坑。
func TestSignatureRecoveryIDIsZeroOrOne(t *testing.T) {
	sig, err := evm.Sign(testPrivateKey, testMessage)
	if err != nil {
		t.Fatalf("Sign error = %v", err)
	}

	body := sig[2:]
	v := body[128:]
	switch v {
	case "00", "01":
		// 期望值。
	default:
		t.Fatalf("recovery id V = %q, want \"00\" or \"01\" (geth returns 0/1, not 27/28)", v)
	}
}

// TestSignInvalidPrivateKey 私钥非法时必须报错，而不是 panic。
func TestSignInvalidPrivateKey(t *testing.T) {
	cases := []struct {
		name string
		pk   string
	}{
		{"too short", "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f3623"},
		{"non hex", "0xzz0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"},
		{"empty", ""},
		{"zero private key", "0x0000000000000000000000000000000000000000000000000000000000000000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := evm.Sign(tc.pk, testMessage); err == nil {
				t.Fatalf("Sign with invalid key %q returned nil error", tc.pk)
			}
		})
	}
}

// TestRecoverAddressInvalidSignature 签名格式非法时必须报错。
func TestRecoverAddressInvalidSignature(t *testing.T) {
	cases := []struct {
		name string
		sig  string
	}{
		{"empty", ""},
		{"too short", "0x" + strings.Repeat("ab", 64)},
		{"too long", "0x" + strings.Repeat("ab", 66)},
		{"non hex", "0x" + strings.Repeat("zz", 65)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := evm.RecoverAddress(tc.sig, testMessage); err == nil {
				t.Fatalf("RecoverAddress(%q) returned nil error", tc.sig)
			}
		})
	}
}

// tamperOneByte 把 s 的第 i 个字节替换成另一个不同的字节。
func tamperOneByte(s string, i int) string {
	b := []byte(s)
	if b[i] == 'a' {
		b[i] = 'b'
	} else {
		b[i] = 'a'
	}
	return string(b)
}
