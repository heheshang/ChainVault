// 本文件是信封加密与密钥版本管理（蓝图 T7.2）。
//
// # 信封加密（Envelope Encryption）
//
//	              ┌─────────────── 主密钥 KEK（env / KMS，永不出进程）
//	              │
//	              ▼
//	随机 DEK ──AES-GCM──► encDEK ──────┐
//	   │                              │  信封 = {keyID, encDEK, nonce, ciphertext}
//	   └──AES-GCM──► ciphertext ──────┘
//
// 两层而不是一层直接加密私钥，理由是两个「成本」不一样：
//
//   - 主密钥的轮换成本：它在 KMS / HSM 里，换一次要改配置、重启、审批。
//   - 数据密钥（DEK）的轮换成本：它只是一个 32 字节随机数，每加密一次就换一个。
//
// 所以：DEK 每个密文一个（一次一密，天然没有 nonce 复用问题），
// 主密钥只负责「把 DEK 包起来」。轮换主密钥时只需重新包 DEK，
// 不需要重新加密所有私钥数据；反过来若直接用主密钥加密私钥，
// 每次轮换都得把所有密文解一遍再加密一遍。
//
// # keyID
//
// keyID 标明「这条密文是哪个版本的主密钥封的」。解密时按 keyID 取对应版本的
// 主密钥，因此轮换后旧密文仍然可解（只要旧版本密钥还在 Provider 里）。
//
// keyID 同时作为 AES-GCM 的 AAD（附加认证数据）：篡改 keyID 会让认证失败，
// 而不是「用错误的主密钥解密得到垃圾明文」。
//
// # nonce
//
// AES-GCM 的 nonce 只能保证在同一个密钥下唯一。这里：
//
//   - DEK 每次加密都是新的随机 32 字节 → DEK 层的 nonce 重复概率可忽略；
//   - 包 DEK 的那一层用同一个主密钥，nonce 必须靠随机生成（12 字节随机数
//     在同一密钥下重复的概率是生日界 2^-32 量级，生产量级足够）；
//     更严格的做法是持久化计数器，但那需要与 KMS 交互，超出本任务范围。
//
// 信封只有一个 nonce 字段，约定：EncDEK = dekNonce(12) || GCM(DEK)，
// Nonce 专指加密 ciphertext 用的 nonce。两个 nonce 都在信封里，永不复用。
//
// # 它保护什么、不保护什么
//
// 保护静态存储：数据库、备份、对象存储里的密文。不保护内存：
// 解密后的私钥在进程里仍是明文，真正的边界是「进程是否可信」，
// 所以主密钥来自 KMS、签名在受限进程里做，才是完整的答案（见 T7.1 自问）。
package wallet

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// ============================================================
// 错误
// ============================================================

var (
	// ErrUnknownKeyID 表示 Provider 不认识这个密钥版本。
	ErrUnknownKeyID = errors.New("wallet: unknown master key id")
	// ErrInvalidMasterKey 表示主密钥长度不是 32 字节。
	ErrInvalidMasterKey = errors.New("wallet: master key must be 32 bytes")
	// ErrDecrypt 表示解密失败（密文/DEK/nonce/keyID 被篡改，或密钥不对）。
	ErrDecrypt = errors.New("wallet: decrypt failed")
	// ErrInvalidEnvelope 表示信封字段缺失或长度不对。
	ErrInvalidEnvelope = errors.New("wallet: invalid envelope")
)

// ============================================================
// 主密钥来源
// ============================================================

// MasterKeyProvider 提供按版本号索引的主密钥。
//
// 生产实现应当是 KMS / HSM 客户端；本包自带环境变量实现。
// 接口刻意只有两个方法：取当前版本号、按版本号取密钥。
type MasterKeyProvider interface {
	// CurrentKeyID 返回加密时使用的主密钥版本。
	CurrentKeyID() string
	// MasterKey 返回指定版本的主密钥（32 字节）。
	MasterKey(ctx context.Context, keyID string) ([]byte, error)
}

// EnvKeyProvider 从环境变量读取主密钥版本表。
//
//	WALLET_MASTER_KEYS=v1:<64 hex>,v2:<64 hex>   密钥版本表
//	WALLET_MASTER_KEY_ID=v2                      当前加密使用的版本
//
// 代码里没有任何默认密钥：缺失或格式错误直接报错。
// 密钥只以十六进制出现在环境里，绝不写进源码或测试常量。
type EnvKeyProvider struct {
	keys    map[string][]byte
	current string
}

// EnvMasterKeysVar / EnvMasterKeyIDVar 是环境变量名。
const (
	EnvMasterKeysVar  = "WALLET_MASTER_KEYS"
	EnvMasterKeyIDVar = "WALLET_MASTER_KEY_ID"
)

// NewEnvKeyProvider 从环境变量构造。
//
// getenv 注入是为了测试可替换（生产传 os.Getenv）。
func NewEnvKeyProvider(getenv func(string) string) (*EnvKeyProvider, error) {
	raw := strings.TrimSpace(getenv(EnvMasterKeysVar))
	if raw == "" {
		return nil, fmt.Errorf("wallet: %s is not set", EnvMasterKeysVar)
	}
	keys := map[string][]byte{}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		id, hexKey, ok := strings.Cut(entry, ":")
		id = strings.TrimSpace(id)
		if !ok || id == "" {
			return nil, fmt.Errorf("wallet: bad %s entry %q (want id:hexkey)", EnvMasterKeysVar, entry)
		}
		key, err := hex.DecodeString(strings.TrimSpace(hexKey))
		if err != nil {
			return nil, fmt.Errorf("wallet: master key %q is not hex: %w", id, err)
		}
		if len(key) != 32 {
			return nil, fmt.Errorf("%w: %q is %d bytes", ErrInvalidMasterKey, id, len(key))
		}
		keys[id] = key
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("wallet: %s has no key entries", EnvMasterKeysVar)
	}
	current := strings.TrimSpace(getenv(EnvMasterKeyIDVar))
	if current == "" {
		return nil, fmt.Errorf("wallet: %s is not set", EnvMasterKeyIDVar)
	}
	if _, ok := keys[current]; !ok {
		return nil, fmt.Errorf("%w: current %q not in %s", ErrUnknownKeyID, current, EnvMasterKeysVar)
	}
	return &EnvKeyProvider{keys: keys, current: current}, nil
}

// CurrentKeyID 实现 MasterKeyProvider。
func (p *EnvKeyProvider) CurrentKeyID() string { return p.current }

// MasterKey 实现 MasterKeyProvider。
func (p *EnvKeyProvider) MasterKey(_ context.Context, keyID string) ([]byte, error) {
	k, ok := p.keys[keyID]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownKeyID, keyID)
	}
	out := make([]byte, len(k))
	copy(out, k)
	return out, nil
}

// KeyIDs 返回所有已知版本（按字典序，便于日志与测试）。
func (p *EnvKeyProvider) KeyIDs() []string {
	ids := make([]string, 0, len(p.keys))
	for id := range p.keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// ============================================================
// 信封
// ============================================================

// Envelope 是一条加密记录。
//
// JSON 字段名就是蓝图约定的 {keyID, encDEK, nonce, ciphertext}。
type Envelope struct {
	// KeyID 是封 DEK 用的主密钥版本。
	KeyID string `json:"keyID"`
	// EncDEK = dekNonce(12B) || AES-GCM(主密钥, DEK)。DEK 本身是 32 字节。
	EncDEK []byte `json:"encDEK"`
	// Nonce 是加密 Ciphertext 用的 12 字节 nonce。
	Nonce []byte `json:"nonce"`
	// Ciphertext 是被 DEK 加密的明文（含 GCM 认证标签）。
	Ciphertext []byte `json:"ciphertext"`
}

// MarshalJSON 让字节字段以 hex 输出（JSON 默认 base64，hex 更好 grep/比对）。
func (e Envelope) MarshalJSON() ([]byte, error) {
	type wire struct {
		KeyID      string `json:"keyID"`
		EncDEK     string `json:"encDEK"`
		Nonce      string `json:"nonce"`
		Ciphertext string `json:"ciphertext"`
	}
	return json.Marshal(wire{
		KeyID:      e.KeyID,
		EncDEK:     hex.EncodeToString(e.EncDEK),
		Nonce:      hex.EncodeToString(e.Nonce),
		Ciphertext: hex.EncodeToString(e.Ciphertext),
	})
}

// UnmarshalJSON 是 MarshalJSON 的逆运算。
func (e *Envelope) UnmarshalJSON(b []byte) error {
	type wire struct {
		KeyID      string `json:"keyID"`
		EncDEK     string `json:"encDEK"`
		Nonce      string `json:"nonce"`
		Ciphertext string `json:"ciphertext"`
	}
	var w wire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	var err error
	if e.EncDEK, err = hex.DecodeString(w.EncDEK); err != nil {
		return fmt.Errorf("%w: encDEK: %v", ErrInvalidEnvelope, err)
	}
	if e.Nonce, err = hex.DecodeString(w.Nonce); err != nil {
		return fmt.Errorf("%w: nonce: %v", ErrInvalidEnvelope, err)
	}
	if e.Ciphertext, err = hex.DecodeString(w.Ciphertext); err != nil {
		return fmt.Errorf("%w: ciphertext: %v", ErrInvalidEnvelope, err)
	}
	e.KeyID = w.KeyID
	return nil
}

// String 只输出可安全记录的部分：版本号与长度，绝不含密文内容。
func (e Envelope) String() string {
	return fmt.Sprintf("Envelope{keyID:%s, encDEK:%dB, nonce:%dB, ciphertext:%dB}",
		e.KeyID, len(e.EncDEK), len(e.Nonce), len(e.Ciphertext))
}

// ============================================================
// 加解密
// ============================================================

const (
	gcmNonceSize = 12
	dekSize      = 32
	// envelopeVersion 进 AAD，未来换格式时可以区分新旧密文。
	envelopeVersion = "chainvault-envelope-v1"
)

// Sealer 用两层 AES-256-GCM 做信封加密。
type Sealer struct {
	keys MasterKeyProvider
}

// NewSealer 构造 Sealer。
func NewSealer(keys MasterKeyProvider) (*Sealer, error) {
	if keys == nil {
		return nil, errors.New("wallet: nil master key provider")
	}
	return &Sealer{keys: keys}, nil
}

// Encrypt 加密明文，返回信封。
//
// 每次调用都生成新的 DEK 与新的 nonce；DEK 在返回前清零。
func (s *Sealer) Encrypt(ctx context.Context, plaintext []byte) (Envelope, error) {
	keyID := s.keys.CurrentKeyID()
	kek, err := s.keys.MasterKey(ctx, keyID)
	if err != nil {
		return Envelope{}, err
	}
	defer wipe(kek)
	if len(kek) != 32 {
		return Envelope{}, fmt.Errorf("%w: %q is %d bytes", ErrInvalidMasterKey, keyID, len(kek))
	}

	dek := make([]byte, dekSize)
	if _, err := rand.Read(dek); err != nil {
		return Envelope{}, fmt.Errorf("wallet: generate dek: %w", err)
	}
	defer wipe(dek)

	// 第一层：主密钥封 DEK。nonce 前置在 encDEK 里。
	kekAEAD, err := newGCM(kek)
	if err != nil {
		return Envelope{}, err
	}
	dekNonce := make([]byte, gcmNonceSize)
	if _, err := rand.Read(dekNonce); err != nil {
		return Envelope{}, fmt.Errorf("wallet: dek nonce: %w", err)
	}
	encDEK := kekAEAD.Seal(dekNonce, dekNonce, dek, dekAAD(keyID))

	// 第二层：DEK 加密明文。
	dekAEAD, err := newGCM(dek)
	if err != nil {
		return Envelope{}, err
	}
	nonce := make([]byte, gcmNonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return Envelope{}, fmt.Errorf("wallet: data nonce: %w", err)
	}
	ciphertext := dekAEAD.Seal(nil, nonce, plaintext, dataAAD(keyID))

	return Envelope{KeyID: keyID, EncDEK: encDEK, Nonce: nonce, Ciphertext: ciphertext}, nil
}

// Decrypt 解密信封。任何字段被篡改都会返回错误，绝不返回部分明文。
func (s *Sealer) Decrypt(ctx context.Context, env Envelope) ([]byte, error) {
	if env.KeyID == "" {
		return nil, fmt.Errorf("%w: missing keyID", ErrInvalidEnvelope)
	}
	if len(env.EncDEK) < gcmNonceSize+gcmOverhead+dekSize || len(env.Nonce) != gcmNonceSize || len(env.Ciphertext) < gcmOverhead {
		return nil, fmt.Errorf("%w: bad field lengths", ErrInvalidEnvelope)
	}
	kek, err := s.keys.MasterKey(ctx, env.KeyID)
	if err != nil {
		return nil, err
	}
	defer wipe(kek)
	if len(kek) != 32 {
		return nil, fmt.Errorf("%w: %q is %d bytes", ErrInvalidMasterKey, env.KeyID, len(kek))
	}

	kekAEAD, err := newGCM(kek)
	if err != nil {
		return nil, err
	}
	dekNonce, wrapped := env.EncDEK[:gcmNonceSize], env.EncDEK[gcmNonceSize:]
	dek, err := kekAEAD.Open(nil, dekNonce, wrapped, dekAAD(env.KeyID))
	if err != nil {
		return nil, fmt.Errorf("%w: unwrap dek: %v", ErrDecrypt, err)
	}
	defer wipe(dek)

	dekAEAD, err := newGCM(dek)
	if err != nil {
		return nil, err
	}
	plaintext, err := dekAEAD.Open(nil, env.Nonce, env.Ciphertext, dataAAD(env.KeyID))
	if err != nil {
		return nil, fmt.Errorf("%w: open payload: %v", ErrDecrypt, err)
	}
	return plaintext, nil
}

// gcmOverhead 是 GCM 认证标签长度（16 字节）。
const gcmOverhead = 16

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("wallet: aes: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("wallet: gcm: %w", err)
	}
	return aead, nil
}

// dekAAD / dataAAD 把「格式版本 + 用途 + keyID」绑进认证标签。
//
// 用途区分让 DEK 的密文不能冒充数据密文（两层即使碰巧同一个密钥也互不通用），
// keyID 让篡改版本号直接认证失败。
func dekAAD(keyID string) []byte  { return []byte(envelopeVersion + "|dek|" + keyID) }
func dataAAD(keyID string) []byte { return []byte(envelopeVersion + "|data|" + keyID) }

// ============================================================
// 私钥信封（业务入口）
// ============================================================

// EncryptPrivateKey 把 32 字节私钥封进信封。
//
// 只接受恰好 32 字节：截断或超长的私钥不该被"善意地"补齐。
func (s *Sealer) EncryptPrivateKey(ctx context.Context, priv []byte) (Envelope, error) {
	if len(priv) != 32 {
		return Envelope{}, fmt.Errorf("wallet: private key must be 32 bytes, got %d", len(priv))
	}
	return s.Encrypt(ctx, priv)
}

// DecryptPrivateKey 解出 32 字节私钥。调用方负责在用完后清零。
func (s *Sealer) DecryptPrivateKey(ctx context.Context, env Envelope) ([]byte, error) {
	priv, err := s.Decrypt(ctx, env)
	if err != nil {
		return nil, err
	}
	if len(priv) != 32 {
		wipe(priv)
		return nil, fmt.Errorf("wallet: decrypted private key is %d bytes, want 32", len(priv))
	}
	return priv, nil
}
