/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package testimpl

import (
	"context"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	fxcommon "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-evm/endorser/storage"
	"github.com/hyperledger/fabric-x-sdk/state"
)

// failingSnapshotter is a state.Snapshotter whose snapshots never open.
type failingSnapshotter struct{ err error }

func (f failingSnapshotter) Snapshot(context.Context) (state.Snapshot, error) { return nil, f.err }

func (f failingSnapshotter) SnapshotAt(context.Context, uint64) (state.Snapshot, error) {
	return nil, f.err
}

func newTestEngineWrapper(kvs state.Snapshotter) *EVMEngineWrapper {
	return NewEVMEngineWrapper("testns", kvs, testEVMConfig(), true, nil)
}

// Execute uses the given block time, or keeps the executor's own when it is zero.
func TestEVMEngineWrapper_ExecuteBlockTime(t *testing.T) {
	for _, tc := range []struct {
		name      string
		blockTime uint64
		want      uint64
	}{
		{"given", 1234, 1234},
		{"zero keeps default", 0, 1_700_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newTestEngineWrapper(storage.NewLightKVS(8))

			res, err := w.Execute(t.Context(), signedCreate(t, 0, codeLogStop), tc.blockTime)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			md, err := fxcommon.UnmarshalExecutionMetadata(res.Payload)
			if err != nil {
				t.Fatalf("payload: %v", err)
			}
			if md.GetTimestamp() != tc.want {
				t.Errorf("timestamp = %d, want %d", md.GetTimestamp(), tc.want)
			}
		})
	}
}

// Balance priming is off until SetBalancePriming enables it.
func TestEVMEngineWrapper_SetBalancePriming(t *testing.T) {
	w := newTestEngineWrapper(storage.NewLightKVS(8))

	ex, err := w.newBalancePrimingExecutor(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ex.Close()
	if _, ok := ex.state.(*BalancePrimingWrapper); ok {
		t.Fatal("priming must be off by default")
	}

	w.SetBalancePriming(&BalancePrimingConfig{Enabled: true, ContractAddress: primedContract})
	ex, err = w.newBalancePrimingExecutor(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ex.Close()
	if _, ok := ex.state.(*BalancePrimingWrapper); !ok {
		t.Fatalf("state = %T, want *BalancePrimingWrapper", ex.state)
	}
}

// Call runs a read-only call against the latest state.
func TestEVMEngineWrapper_Call(t *testing.T) {
	w := newTestEngineWrapper(storage.NewLightKVS(8))
	to := common.HexToAddress("0xdead")

	if _, _, err := w.Call(t.Context(), ethereum.CallMsg{To: &to, Gas: 100_000}, nil); err != nil {
		t.Fatalf("Call: %v", err)
	}
}

// A snapshot that cannot be opened fails Execute and Call with that error.
func TestEVMEngineWrapper_SnapshotFailure(t *testing.T) {
	want := errors.New("snapshot unavailable")
	w := newTestEngineWrapper(failingSnapshotter{err: want})
	to := common.HexToAddress("0xdead")

	if _, err := w.Execute(t.Context(), signedCreate(t, 0, codeLogStop), 0); !errors.Is(err, want) {
		t.Errorf("Execute error = %v, want %v", err, want)
	}
	if _, _, err := w.Call(t.Context(), ethereum.CallMsg{To: &to}, nil); !errors.Is(err, want) {
		t.Errorf("Call error = %v, want %v", err, want)
	}
}
