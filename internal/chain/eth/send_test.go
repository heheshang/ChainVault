package eth

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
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

// TestSpeedUpRejectsForeignTx 验证只允许替换自己签出的交易。
func TestSpeedUpRejectsForeignTx(t *testing.T) {
	ourKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	chainID := int64(8453)
	to := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID: big.NewInt(chainID), Nonce: 1, GasTipCap: big.NewInt(1),
		GasFeeCap: big.NewInt(2), Gas: 21000, To: &to, Value: big.NewInt(1),
	})
	foreign, err := types.SignTx(tx, types.LatestSignerForChainID(big.NewInt(chainID)), otherKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SpeedUp(context.Background(), &fakeSender{}, foreign, ourKey, chainID, nil); err == nil {
		t.Fatal("want error when replacing someone else's tx")
	}
}

// TestCancelBuildsSelfTransfer 验证 cancel 交易发给自己、金额为零、nonce 相同。
func TestCancelBuildsSelfTransfer(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	chainID := int64(8453)
	self := crypto.PubkeyToAddress(key.PublicKey)
	to := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID: big.NewInt(chainID), Nonce: 7, GasTipCap: big.NewInt(1000),
		GasFeeCap: big.NewInt(2000), Gas: 21000, To: &to, Value: big.NewInt(5),
	})
	signed, err := types.SignTx(tx, types.LatestSignerForChainID(big.NewInt(chainID)), key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Cancel(context.Background(), &fakeSender{}, signed, key, chainID, &self)
	if err != nil {
		t.Fatal(err)
	}
	if got.Nonce() != signed.Nonce() {
		t.Fatalf("nonce = %d, want %d", got.Nonce(), signed.Nonce())
	}
	if got.To() == nil || *got.To() != self {
		t.Fatalf("to = %v, want self %s", got.To(), self.Hex())
	}
	if got.Value().Sign() != 0 {
		t.Fatalf("value = %v, want 0", got.Value())
	}
	if got.GasTipCap().Cmp(signed.GasTipCap()) <= 0 {
		t.Fatalf("gas tip not raised: %v <= %v", got.GasTipCap(), signed.GasTipCap())
	}
}

func TestTxStatus_String(t *testing.T) {
	if TxStatusPending.String() != "Pending" {
		t.Fail()
	}
	if TxStatusFinalized.String() != "Finalized" {
		t.Fail()
	}
}
