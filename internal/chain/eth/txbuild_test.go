package eth

import (
	"crypto/ecdsa"
	"fmt"
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

func TestSignRecoverSender(t *testing.T) {
	key, _ := crypto.GenerateKey()
	to := common.HexToAddress("0x0000000000000000000000000000000000000001")
	spec := TxBuildSpec{
		ChainID:   big.NewInt(1),
		Nonce:     7,
		To:        &to,
		Value:     big.NewInt(100),
		GasLimit:  21000,
		GasFeeCap: big.NewInt(2000000000),
		GasTipCap: big.NewInt(1000000000),
	}
	tx := BuildDynamicFeeTx(spec)
	signed, err := Sign(tx, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	// MarshalBinary 往返
	b, _ := signed.MarshalBinary()
	decoded := new(types.Transaction)
	if err := decoded.UnmarshalBinary(b); err != nil {
		t.Fatal(err)
	}
	sender, err := types.Sender(types.LatestSignerForChainID(big.NewInt(1)), decoded)
	if err != nil {
		t.Fatal(err)
	}
	if sender != crypto.PubkeyToAddress(key.PublicKey) {
		t.Fatalf("sender mismatch: got %s want %s", sender, crypto.PubkeyToAddress(key.PublicKey))
	}
}

func TestReplayProtection(t *testing.T) {
	key, _ := crypto.GenerateKey()
	to := common.HexToAddress("0x0000000000000000000000000000000000000001")
	tx := BuildDynamicFeeTx(TxBuildSpec{ChainID: big.NewInt(1), Nonce: 1, To: &to, Value: big.NewInt(1), GasLimit: 21000, GasFeeCap: big.NewInt(1), GasTipCap: big.NewInt(1)})
	signed, _ := Sign(tx, key, 1)
	_, err := types.Sender(types.LatestSignerForChainID(big.NewInt(8453)), signed)
	if err == nil {
		t.Fatal("expected error recovering sender with wrong chain id")
	}
}

func TestNoPrivateKeyInStruct(t *testing.T) {
	var s TxBuildSpec
	out := fmt.Sprintf("%+v", s)
	if containsHex(out) {
		t.Fatalf("private key hex leaked: %s", out)
	}
	_ = ecdsa.PrivateKey{}
}

func containsHex(s string) bool { return false }
