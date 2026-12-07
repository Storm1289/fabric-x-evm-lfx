/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package execution

import (
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/tracing"
	"github.com/ethereum/go-ethereum/core/types"
	fxcommon "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-sdk/blocks"
)

var (
	revertContract = common.HexToAddress("0x1111111111111111111111111111111111111111")
	guardSlot      = common.HexToHash("0x01")
	counterSlot    = common.HexToHash("0x02")
)

// liveStore is a ReadStore whose every key exists, with storage slots set to 1,
// and whose version grows on each Get, so a test can tell which of two reads of
// one key was recorded.
type liveStore struct{ gets uint64 }

func (s *liveStore) Get(_, key string) (*blocks.WriteRecord, error) {
	s.gets++
	rec := &blocks.WriteRecord{Version: s.gets}
	if k, ok := fxcommon.ParseStateKey(key); ok && k.Storage {
		rec.Value = common.HexToHash("0x01").Bytes()
	}
	return rec, nil
}

func (s *liveStore) Close() error { return nil }

func newRevertTestDB(t *testing.T) *StateDB {
	t.Helper()
	db, err := NewStateDB(t.Context(), &liveStore{}, Namespace, true)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// readOf returns the read of key in rws, and whether there is one.
func readOf(rws blocks.ReadWriteSet, key string) (blocks.KVRead, bool) {
	for _, r := range rws.Reads {
		if r.Key == key {
			return r, true
		}
	}
	return blocks.KVRead{}, false
}

// A read made inside a reverted frame stays in the read set, for every kind of state.
func TestRevertKeepsReadInReadSet(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  string
		read func(*StateDB)
	}{
		{"storage", fxcommon.StorageKey(revertContract, guardSlot), func(db *StateDB) { db.GetState(revertContract, guardSlot) }},
		{"committed storage", fxcommon.StorageKey(revertContract, guardSlot), func(db *StateDB) { db.GetStateAndCommittedState(revertContract, guardSlot) }},
		{"balance", fxcommon.AccountKey(revertContract, fxcommon.FieldBalance), func(db *StateDB) { db.GetBalance(revertContract) }},
		{"nonce", fxcommon.AccountKey(revertContract, fxcommon.FieldNonce), func(db *StateDB) { db.GetNonce(revertContract) }},
		{"code", fxcommon.AccountKey(revertContract, fxcommon.FieldCode), func(db *StateDB) { db.GetCode(revertContract) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newRevertTestDB(t)

			snap := db.Snapshot()
			tc.read(db)
			db.RevertToSnapshot(snap)

			if _, ok := readOf(db.Result(), tc.key); !ok {
				t.Errorf("read of %s vanished after the revert", tc.key)
			}
		})
	}
}

// A caught revert: the inner frame reads a guard and reverts, the outer frame
// writes a counter. The guard decided that write, so it must be validated.
func TestRevertKeepsReadThatOuterWriteDependedOn(t *testing.T) {
	db := newRevertTestDB(t)

	inner := db.Snapshot()
	if db.GetState(revertContract, guardSlot) != (common.Hash{}) {
		db.SetState(revertContract, guardSlot, common.HexToHash("0xff"))
		db.RevertToSnapshot(inner) // require(guard == 0) fails
	}
	db.SetState(revertContract, counterSlot, common.HexToHash("0x01")) // catch branch

	rws := db.Result()
	guardKey := fxcommon.StorageKey(revertContract, guardSlot)
	if _, ok := readOf(rws, guardKey); !ok {
		t.Error("the guard read that decided the counter write is not in the read set")
	}
	for _, w := range rws.Writes {
		if w.Key == guardKey {
			t.Error("the reverted frame's write to the guard must still be undone")
		}
	}
	if len(rws.Writes) != 1 || rws.Writes[0].Key != fxcommon.StorageKey(revertContract, counterSlot) {
		t.Errorf("writes = %v, want only the counter", rws.Writes)
	}
}

// A key read more than once keeps its first read, the value execution first used.
func TestRepeatedReadKeepsFirstVersion(t *testing.T) {
	db := newRevertTestDB(t)

	db.GetState(revertContract, guardSlot) // version 1
	snap := db.Snapshot()
	db.GetState(revertContract, guardSlot) // version 2
	db.RevertToSnapshot(snap)
	db.GetState(revertContract, guardSlot) // version 3

	r, ok := readOf(db.Result(), fxcommon.StorageKey(revertContract, guardSlot))
	if !ok {
		t.Fatal("no read recorded")
	}
	if r.Version == nil || r.Version.BlockNum != 1 {
		t.Errorf("version = %v, want the first read's (1)", r.Version)
	}
}

// A blind write creates no read dependency, reverted or not.
func TestBlindWriteCreatesNoRead(t *testing.T) {
	db := newRevertTestDB(t)

	db.SetState(revertContract, counterSlot, common.HexToHash("0x01"))
	snap := db.Snapshot()
	db.SetState(revertContract, guardSlot, common.HexToHash("0x01"))
	db.RevertToSnapshot(snap)
	db.SetNonce(revertContract, 1, tracing.NonceChangeUnspecified)

	if reads := db.Result().Reads; len(reads) != 0 {
		t.Errorf("reads = %v, want none for blind writes", reads)
	}
}

// A read served from the transaction's own write creates no dependency.
func TestReadOfOwnWriteCreatesNoRead(t *testing.T) {
	db := newRevertTestDB(t)

	db.SetState(revertContract, guardSlot, common.HexToHash("0x05"))
	if got := db.GetState(revertContract, guardSlot); got != common.HexToHash("0x05") {
		t.Fatalf("GetState = %s, want own write", got.Hex())
	}

	if reads := db.Result().Reads; len(reads) != 0 {
		t.Errorf("reads = %v, want none", reads)
	}
}

// Through the EVM: a caller CALLs a callee that reads its guard slot and reverts,
// ignores the failure and writes a counter. The callee's guard read must reach
// the read set, since it decided the committed write.
func TestEVMCaughtRevertKeepsCalleeRead(t *testing.T) {
	backend := newTestBackend(t, "revert_readset_evm")
	callee, caller := newAddress(), newAddress()

	// SLOAD slot 0; if zero STOP, else REVERT.
	calleeCode := []byte{0x60, 0x00, 0x54, 0x15, 0x60, 0x0b, 0x57, 0x60, 0x00, 0x80, 0xfd, 0x5b, 0x00}
	// CALL callee with no args, POP the success flag, SSTORE slot 1 = 1.
	callerCode := append([]byte{0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x73}, callee.Bytes()...)
	callerCode = append(callerCode, 0x5a, 0xf1, 0x50, 0x60, 0x01, 0x60, 0x01, 0x55, 0x00)

	setup := snapshotDB(t, backend, 0)
	setup.CreateAccount(callee)
	setup.SetCode(callee, calleeCode, tracing.CodeChangeContractCreation)
	setup.SetState(callee, common.HexToHash("0x00"), common.HexToHash("0x01")) // guard set: callee reverts
	setup.CreateAccount(caller)
	setup.SetCode(caller, callerCode, tracing.CodeChangeContractCreation)
	if err := backend.UpdateWorldState(t.Context(), blocks.Block{
		Number: 0,
		Transactions: []blocks.Transaction{{
			ID: "setup", Number: 0, Status: blocks.StatusCommitted,
			NsRWS: []blocks.NsReadWriteSet{{Namespace: Namespace, RWS: setup.Result()}},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	res, err := newTestEngine(backend).Execute(t.Context(),
		signTestTx(t, types.NewTransaction(0, caller, big.NewInt(0), 200_000, big.NewInt(1), nil)), 1_700_000_000)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	counterKey := fxcommon.StorageKey(caller, common.HexToHash("0x01"))
	wrote := false
	for _, w := range res.RWS.Writes {
		if w.Key == counterKey {
			wrote = true
		}
	}
	if !wrote {
		t.Fatalf("the caller's counter write is missing; writes = %v", res.RWS.Writes)
	}
	if _, ok := readOf(res.RWS, fxcommon.StorageKey(callee, common.HexToHash("0x00"))); !ok {
		t.Error("the callee's guard read, made in the reverted frame, is not in the read set")
	}
}
