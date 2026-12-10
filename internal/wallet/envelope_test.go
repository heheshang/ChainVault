package wallet

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// 主密钥只在测试里随机生成，绝不硬编码：
//
//	主密钥一旦写进常量，就等于写进了 git 历史，永远不会再是秘密。
//	这里每个用例现生成一个，只存在于本次进程内存里。
func testProvider(t *testing.T, current string, ids ...string) *mapKeyProvider {
	t.Helper()
	keys := map[string][]byte{}
	for _, id := range ids {
		k := make([]byte, 32)
		if _, err := rand.Read(k); err != nil {
			t.Fatal(err)
		}
		keys[id] = k
	}
	if current == "" {
		current = ids[len(ids)-1]
	}
	return &mapKeyProvider{keys: keys, current: current}
}

// mapKeyProvider 是内存版 Provider（测试与集成用）。
type mapKeyProvider struct {
	keys    map[string][]byte
	current string
}

func (p *mapKeyProvider) CurrentKeyID() string { return p.current }

func (p *mapKeyProvider) MasterKey(_ context.Context, id string) ([]byte, error) {
	k, ok := p.keys[id]
	if !ok {
		return nil, ErrUnknownKeyID
	}
	out := make([]byte, len(k))
	copy(out, k)
	return out, nil
}

var testPrivateKey = mustDecodeHex("4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318")

func mustDecodeHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

// TestEncryptDecryptRoundTrip 覆盖验收第一条：加密→解密→派生地址与原文一致。
func TestEncryptDecryptRoundTrip(t *testing.T) {
	ctx := context.Background()
	s, err := NewSealer(testProvider(t, "v1", "v1"))
	if err != nil {
		t.Fatal(err)
	}
	env, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	if env.KeyID != "v1" {
		t.Fatalf("keyID = %q", env.KeyID)
	}
	got, err := s.DecryptPrivateKey(ctx, env)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(got, testPrivateKey) {
		t.Fatal("private key mismatch after round trip")
	}
	// 派生地址也要一致。
	wantAddr, err := addressOfHex(testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	gotAddr, err := addressOfHex(got)
	if err != nil {
		t.Fatal(err)
	}
	if wantAddr != gotAddr {
		t.Fatalf("address %s != %s", gotAddr, wantAddr)
	}
}

// TestTamperAnyByteFails 覆盖验收第二条：
// 篡改密文（以及 DEK、nonce、keyID）任意 1 字节 → 解密失败，不返回垃圾明文。
func TestTamperAnyByteFails(t *testing.T) {
	ctx := context.Background()
	s, err := NewSealer(testProvider(t, "v1", "v1", "v2"))
	if err != nil {
		t.Fatal(err)
	}
	env, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}

	tamper := func(name string, mutate func(e *Envelope)) {
		e := env
		e.EncDEK = append([]byte(nil), env.EncDEK...)
		e.Nonce = append([]byte(nil), env.Nonce...)
		e.Ciphertext = append([]byte(nil), env.Ciphertext...)
		mutate(&e)
		got, err := s.DecryptPrivateKey(ctx, e)
		if err == nil {
			t.Fatalf("%s: tampered envelope decrypted to %x", name, got)
		}
		if !errors.Is(err, ErrDecrypt) {
			t.Fatalf("%s: err = %v, want ErrDecrypt", name, err)
		}
	}

	// 每个字段的每一字节都翻一次。
	for i := range env.Ciphertext {
		i := i
		tamper("ciphertext", func(e *Envelope) { e.Ciphertext[i] ^= 0x01 })
	}
	for i := range env.EncDEK {
		i := i
		tamper("encDEK", func(e *Envelope) { e.EncDEK[i] ^= 0x01 })
	}
	for i := range env.Nonce {
		i := i
		tamper("nonce", func(e *Envelope) { e.Nonce[i] ^= 0x01 })
	}
	tamper("keyID", func(e *Envelope) { e.KeyID = "v2" })
}

// TestCiphertextHidesPrivateKey 覆盖验收第三条：
// 密文（含 JSON 序列化后的 hex）里 grep 不到私钥的任何 8 字节片段。
func TestCiphertextHidesPrivateKey(t *testing.T) {
	ctx := context.Background()
	s, err := NewSealer(testProvider(t, "v1", "v1"))
	if err != nil {
		t.Fatal(err)
	}
	env, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	js, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	haystacks := [][]byte{
		env.Ciphertext,
		env.EncDEK,
		[]byte(hex.EncodeToString(env.Ciphertext)),
		js,
	}
	for off := 0; off+8 <= len(testPrivateKey); off++ {
		frag := testPrivateKey[off : off+8]
		for h, hays := range haystacks {
			if bytes.Contains(hays, frag) {
				t.Fatalf("8-byte fragment %x at offset %d found in blob %d", frag, off, h)
			}
		}
	}
}

// TestKeyRotationOldCiphertextStillDecrypts 覆盖验收第四条：
// 主密钥轮换后，旧 keyID 的密文仍可解。
func TestKeyRotationOldCiphertextStillDecrypts(t *testing.T) {
	ctx := context.Background()
	p := testProvider(t, "v1", "v1", "v2")
	s, err := NewSealer(p)
	if err != nil {
		t.Fatal(err)
	}
	oldEnv, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	if oldEnv.KeyID != "v1" {
		t.Fatalf("keyID = %q", oldEnv.KeyID)
	}

	// 轮换：当前版本改为 v2。
	p.current = "v2"
	newEnv, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	if newEnv.KeyID != "v2" {
		t.Fatalf("new keyID = %q", newEnv.KeyID)
	}
	if bytes.Equal(oldEnv.EncDEK, newEnv.EncDEK) {
		t.Fatal("encDEK should differ across keys")
	}

	for name, env := range map[string]Envelope{"old": oldEnv, "new": newEnv} {
		got, err := s.DecryptPrivateKey(ctx, env)
		if err != nil {
			t.Fatalf("%s: decrypt: %v", name, err)
		}
		if !bytes.Equal(got, testPrivateKey) {
			t.Fatalf("%s: wrong plaintext", name)
		}
	}

	// 删掉旧版本后，旧密文必须明确报「未知版本」，而不是解出垃圾。
	delete(p.keys, "v1")
	if _, err := s.DecryptPrivateKey(ctx, oldEnv); !errors.Is(err, ErrUnknownKeyID) {
		t.Fatalf("err = %v, want ErrUnknownKeyID", err)
	}
}

// TestFreshDEKPerEncryption 证明同一明文两次加密结果不同（DEK 每次都是新的）。
func TestFreshDEKPerEncryption(t *testing.T) {
	ctx := context.Background()
	s, _ := NewSealer(testProvider(t, "v1", "v1"))
	a, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(a.Ciphertext, b.Ciphertext) || bytes.Equal(a.EncDEK, b.EncDEK) || bytes.Equal(a.Nonce, b.Nonce) {
		t.Fatal("two encryptions of the same plaintext share material")
	}
}

// TestEncryptRejectsWrongKeyLength 覆盖私钥长度校验。
func TestEncryptRejectsWrongKeyLength(t *testing.T) {
	ctx := context.Background()
	s, _ := NewSealer(testProvider(t, "v1", "v1"))
	for _, n := range []int{0, 31, 33} {
		if _, err := s.EncryptPrivateKey(ctx, make([]byte, n)); err == nil {
			t.Fatalf("len %d: want error", n)
		}
	}
}

// TestEnvelopeJSONHex 覆盖序列化格式：字节字段是 hex，字符串化不含密文。
func TestEnvelopeJSONHex(t *testing.T) {
	ctx := context.Background()
	s, _ := NewSealer(testProvider(t, "v1", "v1"))
	env, err := s.EncryptPrivateKey(ctx, testPrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	js, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]string
	if err := json.Unmarshal(js, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"keyID", "encDEK", "nonce", "ciphertext"} {
		if decoded[f] == "" {
			t.Fatalf("missing field %q in %s", f, js)
		}
	}
	if _, err := hex.DecodeString(decoded["ciphertext"]); err != nil {
		t.Fatalf("ciphertext not hex: %v", err)
	}
	var back Envelope
	if err := json.Unmarshal(js, &back); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(back.Ciphertext, env.Ciphertext) || back.KeyID != env.KeyID {
		t.Fatal("round trip through JSON lost data")
	}
	// String() 只能暴露长度，不能含密文 hex。
	if str := env.String(); strings.Contains(str, hex.EncodeToString(env.Ciphertext)[:16]) {
		t.Fatalf("String() leaks ciphertext: %s", str)
	}
}

// TestEnvKeyProvider 覆盖「主密钥从环境读、代码零硬编码」的读取路径。
func TestEnvKeyProvider(t *testing.T) {
	hexA := strings.Repeat("a1", 32)
	hexB := strings.Repeat("b2", 32)
	env := map[string]string{
		EnvMasterKeysVar:  "v1:" + hexA + ", v2:" + hexB,
		EnvMasterKeyIDVar: "v2",
	}
	getenv := func(k string) string { return env[k] }

	p, err := NewEnvKeyProvider(getenv)
	if err != nil {
		t.Fatal(err)
	}
	if p.CurrentKeyID() != "v2" {
		t.Fatalf("current = %q", p.CurrentKeyID())
	}
	if ids := p.KeyIDs(); len(ids) != 2 || ids[0] != "v1" || ids[1] != "v2" {
		t.Fatalf("ids = %v", ids)
	}
	k, err := p.MasterKey(context.Background(), "v1")
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(k) != hexA {
		t.Fatal("wrong key material")
	}

	bad := []map[string]string{
		{},                               // 全缺
		{EnvMasterKeysVar: "v1:" + hexA}, // 缺 current
		{EnvMasterKeysVar: "v1:zz"},      // 非 hex
		{EnvMasterKeysVar: "v1:aabb", EnvMasterKeyIDVar: "v1"},    // 长度不对
		{EnvMasterKeysVar: "v1:" + hexA, EnvMasterKeyIDVar: "v9"}, // current 不存在
		{EnvMasterKeysVar: "novalue", EnvMasterKeyIDVar: "v1"},    // 缺冒号
	}
	for i, e := range bad {
		if _, err := NewEnvKeyProvider(func(k string) string { return e[k] }); err == nil {
			t.Fatalf("case %d: want error", i)
		}
	}
}

// addressOfHex 由私钥 hex 派生 EIP-55 地址（保护性辅助函数）。
func addressOfHex(privHex []byte) (string, error) {
	k, err := PrivateKeyFromHex(hex.EncodeToString(privHex))
	if err != nil {
		return "", err
	}
	defer zeroECDSAKey(k)
	return ChecksumHex(AddressFromPrivateKey(k)), nil
}
