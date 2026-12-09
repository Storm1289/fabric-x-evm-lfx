/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package app

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-evm/endorser/config"
	"github.com/hyperledger/fabric-x-evm/endorser/execution"
	estorage "github.com/hyperledger/fabric-x-evm/endorser/storage"
	"github.com/hyperledger/fabric-x-sdk/state"
	"github.com/hyperledger/fabric-x-sdk/state/pebble"
	"github.com/hyperledger/fabric-x-sdk/state/queryservice"
)

// TestNewEndorserCore_Database checks which store each database setting builds.
func TestNewEndorserCore_Database(t *testing.T) {
	evmCfg := execution.EVMConfig{ChainConfig: common.BuildChainConfig(4011)}

	tests := []struct {
		name     string
		db       func(dir string) config.DB
		testImpl bool
		// check inspects the store; dir is the test's temp dir.
		check   func(t *testing.T, kvs estorage.KVS, dir string)
		wantErr bool
	}{
		{
			name: "memory",
			db:   func(string) config.DB { return config.DB{Database: config.DBMemory} },
			check: func(t *testing.T, kvs estorage.KVS, _ string) {
				if _, ok := kvs.(*estorage.LightKVS); !ok {
					t.Errorf("kvs is %T, want *storage.LightKVS", kvs)
				}
			},
		},
		{
			name:     "memory, test RPC",
			db:       func(string) config.DB { return config.DB{Database: config.DBMemory} },
			testImpl: true,
			check: func(t *testing.T, kvs estorage.KVS, _ string) {
				// evm_revert needs a Revertible store.
				if _, ok := kvs.(estorage.Revertible); !ok {
					t.Errorf("kvs is %T, want a storage.Revertible", kvs)
				}
			},
		},
		{
			name: "sqlite",
			db: func(dir string) config.DB {
				return config.DB{Database: config.DBSQLite, ConnString: filepath.Join(dir, "endorser.db")}
			},
			check: func(t *testing.T, kvs estorage.KVS, dir string) {
				if _, ok := kvs.(*state.VersionedDB); !ok {
					t.Errorf("kvs is %T, want *state.VersionedDB", kvs)
				}
				if _, err := os.Stat(filepath.Join(dir, "endorser.db")); err != nil {
					t.Errorf("database file not created: %v", err)
				}
			},
		},
		{
			name: "pebble",
			db:   func(dir string) config.DB { return config.DB{Database: config.DBPebble, ConnString: dir} },
			check: func(t *testing.T, kvs estorage.KVS, dir string) {
				if _, ok := kvs.(*pebble.KVS); !ok {
					t.Errorf("kvs is %T, want *pebble.KVS", kvs)
				}
				if entries, err := os.ReadDir(dir); err != nil || len(entries) == 0 {
					t.Errorf("pebble did not open in the configured directory: %d entries, %v", len(entries), err)
				}
			},
		},
		{
			name: "query service",
			// The gRPC client connects lazily, so no server is needed.
			db: func(string) config.DB {
				return config.DB{Database: config.DBQueryService, QueryService: &common.ClientConfig{
					Endpoint: &common.Endpoint{Host: "127.0.0.1", Port: 1},
				}}
			},
			check: func(t *testing.T, kvs estorage.KVS, _ string) {
				if _, ok := kvs.(*queryservice.Store); !ok {
					t.Errorf("kvs is %T, want *queryservice.Store", kvs)
				}
			},
		},
		{
			name:    "unknown",
			db:      func(string) config.DB { return config.DB{Database: "nope"} },
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			_, kvs, _, err := NewEndorserCore(tc.db(dir), "mychannel", "basic", common.ProtocolFabricX, nil, evmCfg, tc.testImpl, config.Endorser{})
			if tc.wantErr {
				if err == nil {
					_ = kvs.Close()
					t.Fatal("NewEndorserCore succeeded, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("NewEndorserCore: %v", err)
			}
			t.Cleanup(func() { _ = kvs.Close() })
			tc.check(t, kvs, dir)
		})
	}
}
