package eth

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// fakeReceiptFetcher
type fakeRF struct {
	receipt *types.Receipt
	err     error
	calls   int
}

func (f *fakeRF) TransactionReceipt(_ context.Context, _ common.Hash) (*types.Receipt, error) {
	f.calls++
	return f.receipt, f.err
}

type fakeHead struct{ n uint64 }

func (f *fakeHead) BlockNumber(_ context.Context) (uint64, error) { return f.n, nil }

func TestWaitReceipt_Timeout(t *testing.T) {
	rf := &fakeRF{receipt: nil, err: nil}
	h := &fakeHead{n: 1}
	_, _, err := WaitReceipt(context.Background(), rf, h, common.HexToHash("0x1234"), 100*time.Millisecond)
	if !errors.Is(err, ErrTxStatusUnknown) {
		t.Fatalf("expected ErrTxStatusUnknown, got %v", err)
	}
}

func TestSendTx_AlreadyKnown(t *testing.T) {
	// 通过 apperr.ErrAlreadyKnown 模拟
	sender := &fakeSender{err: errors.New("already known")}
	err := SendTx(context.Background(), sender, nil)
	// nil tx
	if err == nil {
		t.Fatal("expected error for nil tx")
	}
}

type fakeSender struct{ err error }

func (f *fakeSender) SendTransaction(_ context.Context, _ *types.Transaction) error {
	return f.err
}

func TestVerifyChainID_Mismatch(t *testing.T) {
	c := &fakeChainID{val: big.NewInt(1)}
	err := VerifyChainID(context.Background(), c, 8453)
	if err == nil {
		t.Fatal("expected mismatch error")
	}
}

type fakeChainID struct{ val *big.Int }

func (f *fakeChainID) ChainID(_ context.Context) (*big.Int, error) { return f.val, nil }

func TestTxStatus_String(t *testing.T) {
	if TxStatusPending.String() != "Pending" {
		t.Fail()
	}
	if TxStatusFinalized.String() != "Finalized" {
		t.Fail()
	}
}
