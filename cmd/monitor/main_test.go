package main

import (
	"math/big"
	"testing"
)

func TestFormatEther(t *testing.T) {
	tests := []struct {
		name string
		wei  string
		want string
	}{
		{"zero", "0", "0"},
		{"one wei", "1", "0.000000000000000001"},
		{"one ether", "1000000000000000000", "1"},
		{"one and a half ether", "1500000000000000000", "1.5"},
		{"trailing zeros trimmed", "1230000000000000000", "1.23"},
		{"gwei", "1000000000", "0.000000001"},
		{"dev faucet balance (2^256-9)", "115792089237316195423570985008687907853269984665640564039457584007913129639927",
			"115792089237316195423570985008687907853269984665640564039457.584007913129639927"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wei, ok := new(big.Int).SetString(tt.wei, 10)
			if !ok {
				t.Fatalf("invalid wei %q", tt.wei)
			}
			if got := formatEther(wei); got != tt.want {
				t.Fatalf("formatEther(%s) = %q, want %q", tt.wei, got, tt.want)
			}
		})
	}
}
