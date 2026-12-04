/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package testimpl

import (
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/tracing"
	"github.com/hyperledger/fabric-x-evm/endorser/execution"
	"github.com/hyperledger/fabric-x-evm/endorser/storage"
)

var (
	primedContract = common.HexToAddress("0x1111111111111111111111111111111111111111")
	otherContract  = common.HexToAddress("0x2222222222222222222222222222222222222222")
	balanceSlot    = common.HexToHash("0x01")
)

func newTestWrapper(t *testing.T) *BalancePrimingWrapper {
	t.Helper()
	snap, err := storage.NewLightKVS(8).Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { snap.Close() })
	db, err := execution.NewStateDB(t.Context(), snap, "testns", true)
	if err != nil {
		t.Fatal(err)
	}
	return NewBalancePrimingWrapper(db, primedContract, 0)
}

// Before SetSender the wrapper passes reads through untouched.
func TestBalancePrimingWrapper_InactiveUntilSetSender(t *testing.T) {
	w := newTestWrapper(t)

	if got := w.GetState(primedContract, balanceSlot); got != (common.Hash{}) {
		t.Errorf("GetState = %s, want zero before SetSender", got.Hex())
	}
}

// An empty slot of the configured contract reads as the primed value.
func TestBalancePrimingWrapper_PrimesEmptySlot(t *testing.T) {
	w := newTestWrapper(t)
	w.SetSender()

	if got, want := w.GetState(primedContract, balanceSlot), common.BytesToHash(primeValue.Bytes()); got != want {
		t.Errorf("GetState = %s, want primed %s", got.Hex(), want.Hex())
	}
}

// The primed value is only read, never written, so it cannot reach the ledger.
func TestBalancePrimingWrapper_PrimedValueIsNotWritten(t *testing.T) {
	w := newTestWrapper(t)
	w.SetSender()
	w.GetState(primedContract, balanceSlot)

	if writes := w.Result().Writes; len(writes) != 0 {
		t.Errorf("writes = %v, want none", writes)
	}
}

// A slot that already holds a value is returned as stored.
func TestBalancePrimingWrapper_KeepsExistingValue(t *testing.T) {
	w := newTestWrapper(t)
	stored := common.HexToHash("0x05")
	w.SetState(primedContract, balanceSlot, stored)
	w.SetSender()

	if got := w.GetState(primedContract, balanceSlot); got != stored {
		t.Errorf("GetState = %s, want stored %s", got.Hex(), stored.Hex())
	}
}

// Other contracts are never primed.
func TestBalancePrimingWrapper_IgnoresOtherContracts(t *testing.T) {
	w := newTestWrapper(t)
	w.SetSender()

	if got := w.GetState(otherContract, balanceSlot); got != (common.Hash{}) {
		t.Errorf("GetState = %s, want zero for another contract", got.Hex())
	}
}

// GetNonce returns the stored nonce until SetExpectedNonce, then the expected one.
func TestBalancePrimingWrapper_NoncePriming(t *testing.T) {
	w := newTestWrapper(t)
	sender := common.HexToAddress("0x3333333333333333333333333333333333333333")
	w.SetNonce(sender, 3, tracing.NonceChangeUnspecified)

	if got := w.GetNonce(sender); got != 3 {
		t.Errorf("GetNonce = %d, want stored 3", got)
	}

	w.SetExpectedNonce(9)
	if got := w.GetNonce(sender); got != 9 {
		t.Errorf("GetNonce = %d, want expected 9", got)
	}
}
