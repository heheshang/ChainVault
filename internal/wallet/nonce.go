// Package wallet 提供 nonce 分配器与单地址串行派发器（蓝图 T5.3）。
package wallet

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
)

// NonceAllocator 是链上 nonce 读取能力。
type NonceAllocator interface {
	// PendingNonce 返回地址在 pending 状态下的 nonce（下一笔该用的值）。
	PendingNonce(ctx context.Context, addr string) (uint64, error)
}

// NonceStore 是本地已用 nonce 的持久化存储。
type NonceStore interface {
	// Load 读取本地已分配的最大 nonce（不存在返回 0, false）。
	Load(ctx context.Context, addr string) (uint64, bool, error)
	// Save 保存本地已分配的最大 nonce。
	Save(ctx context.Context, addr string, nonce uint64) error
}

// NonceManager 单地址串行 nonce 分配器。
//
// localNonce = max(chainPending, localUsed) + 1
// 用互斥锁保证同一地址串行派发，避免两 goroutine 抢同一 nonce。
type NonceManager struct {
	mu       sync.Mutex
	alloc    NonceAllocator
	store    NonceStore
	addr     string
	localMax uint64
	loaded   bool
}

// NewNonceManager 创建 NonceManager。
func NewNonceManager(addr string, alloc NonceAllocator, store NonceStore) *NonceManager {
	return &NonceManager{addr: addr, alloc: alloc, store: store}
}

// Allocate 分配下一个 nonce（串行）。
func (m *NonceManager) Allocate(ctx context.Context) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 首次加载本地已用最大值
	if !m.loaded {
		if m.store != nil {
			v, ok, err := m.store.Load(ctx, m.addr)
			if err != nil {
				return 0, fmt.Errorf("wallet: load local nonce: %w", err)
			}
			if ok {
				m.localMax = v
			}
		}
		m.loaded = true
	}

	// 对链上 pending nonce
	chainPending, err := m.alloc.PendingNonce(ctx, m.addr)
	if err != nil {
		return 0, fmt.Errorf("wallet: pending nonce: %w", err)
	}

	// 自愈对齐：链上 nonce 比本地大
	if chainPending > m.localMax+1 {
		slog.WarnContext(ctx, "chain pending nonce ahead of local, realigning",
			"addr", m.addr, "chainPending", chainPending, "localMax", m.localMax)
		m.localMax = chainPending - 1
	}

	next := m.localMax + 1
	if chainPending > next {
		next = chainPending
	}
	m.localMax = next
	if m.store != nil {
		if err := m.store.Save(ctx, m.addr, m.localMax); err != nil {
			return 0, fmt.Errorf("wallet: save local nonce: %w", err)
		}
	}
	return next, nil
}

// Confirm 在交易确认后再次对链上 nonce，对不上就停并告警。
func (m *NonceManager) Confirm(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	chainPending, err := m.alloc.PendingNonce(ctx, m.addr)
	if err != nil {
		return fmt.Errorf("wallet: confirm pending nonce: %w", err)
	}
	if chainPending != m.localMax+1 {
		slog.ErrorContext(ctx, "nonce mismatch after confirm, halting",
			"addr", m.addr, "chainPending", chainPending, "localMax", m.localMax)
		return fmt.Errorf("wallet: nonce mismatch: chain=%d local=%d", chainPending, m.localMax)
	}
	return nil
}
