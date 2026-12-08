package config

import (
	"os"
	"testing"
)

func TestConfig(t *testing.T) {
	config, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if config == nil {
		t.Fatal("config is nil")
	}
	if config.RPCURL == "" {
		t.Fatal("RP_CURL is not set")
	}
	if config.ChainID == "" {
		t.Fatal("ChainID is not set")
	}
	if config.DatabaseURL == "" {
		t.Fatal("DatabaseURL is not set")
	}
	if config.Address.Hex() != os.Getenv("ADDRESS") {
		t.Fatal("Address is not a valid address")
	}

}
