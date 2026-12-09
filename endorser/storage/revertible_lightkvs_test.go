/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package storage

import (
	"testing"

	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/blocks/fabricx"
	"github.com/hyperledger/fabric-x-sdk/state"
)

// update (test only) atomically applies a batch of updates to the store, deriving the
// block number from the batch's first entry (0 for an empty batch).
func (kvs *RevertibleLightKVS) update(updates []KeyValueVersion) error {
	blockNum := uint64(0)
	if len(updates) > 0 {
		blockNum = updates[0].BlockNum
	}
	return kvs.applyBlockSequential(blockNum, updates)
}

func TestNewRevertibleLightKVS(t *testing.T) {
	base := NewLightKVS(2)
	kvs := NewRevertibleLightKVS(base)
	if kvs == nil {
		t.Fatal("NewRevertibleLightKVS returned nil")
	}
	if kvs.NextIndex.Load() != 0 {
		t.Errorf("expected NextIndex reset to 0, got %d", kvs.NextIndex.Load())
	}
}

// TestRevertibleLightKVS_SatisfiesRevertible is a compile-time-ish check that the
// type gateway/app and gateway/testimpl rely on actually implements Revertible.
func TestRevertibleLightKVS_SatisfiesRevertible(t *testing.T) {
	var _ Revertible = NewRevertibleLightKVS(NewLightKVS(2))
}

// TestRevertibleLightKVS_RevertToBlock exercises the same sequence Hardhat's
// evm_snapshot/evm_revert drives: commit a couple of blocks, then roll back to an
// earlier one and verify reads reflect the rolled-back state.
func TestRevertibleLightKVS_RevertToBlock(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))

	// Block 1: key1 = v1
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v1"), BlockNum: 1, TxNum: 0, TxID: "tx1"},
	}); err != nil {
		t.Fatalf("Update block 1 failed: %v", err)
	}

	// Block 2: key1 = v2, key2 = vB (new key)
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v2"), BlockNum: 2, TxNum: 0, TxID: "tx2"},
		{Key: "ns1:key2", Value: []byte("vB"), BlockNum: 2, TxNum: 1, TxID: "tx2b"},
	}); err != nil {
		t.Fatalf("Update block 2 failed: %v", err)
	}

	if err := kvs.RevertToBlock(1); err != nil {
		t.Fatalf("RevertToBlock(1) failed: %v", err)
	}

	blockNum, err := kvs.BlockNumber(t.Context())
	if err != nil {
		t.Fatalf("BlockNumber failed: %v", err)
	}
	if blockNum != 1 {
		t.Errorf("expected block number 1 after revert, got %d", blockNum)
	}

	reader, err := kvs.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	defer reader.Close()

	// key1 reads back its block-1 value and version: the network rewinds its
	// world state with the store, so the old version is the one it validates.
	record1, err := reader.Get("ns1", "key1")
	if err != nil {
		t.Fatalf("Get key1 failed: %v", err)
	}
	if record1 == nil || string(record1.Value) != "v1" {
		t.Errorf("expected key1 = 'v1' after revert, got %+v", record1)
	} else if record1.Version != 0 {
		t.Errorf("key1 version = %d after revert, want its block-1 version 0", record1.Version)
	}

	// key2 was created after the revert target, so it is gone.
	record2, err := reader.Get("ns1", "key2")
	if err != nil {
		t.Fatalf("Get key2 failed: %v", err)
	}
	if record2 != nil {
		t.Errorf("key2 should be absent after revert, got %+v", record2)
	}
}

// TestRevertibleLightKVS_RevertedReadsValidateUnderFabricX pins the agreement
// evm_revert depends on: the testnode rewinds this store and fabrictest's world
// state (a state.RevertibleDB) to the same block, and a transaction simulated
// afterwards must validate against that world state.
//
// It reads a key that existed at the revert target but was overwritten after it,
// and a key first written after it, building each read the way getStateFromStore
// does under monotonic versions.
func TestRevertibleLightKVS_RevertedReadsValidateUnderFabricX(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))
	ledger, err := state.NewRevertibleDB("ch", ":memory:")
	if err != nil {
		t.Fatalf("NewRevertibleDB: %v", err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	ctx := t.Context()

	// Block 1 is the snapshot Hardhat's loadFixture comes back to; block 2
	// overwrites one key and creates another.
	for _, b := range []blocks.Block{
		mkBlock(1, 0, "tx1", true, "ns1", blocks.KVWrite{Key: "kept", Value: []byte("v1")}),
		mkBlock(2, 0, "tx2", true, "ns1",
			blocks.KVWrite{Key: "kept", Value: []byte("v2")},
			blocks.KVWrite{Key: "fresh", Value: []byte("vB")}),
	} {
		if err := kvs.Handle(ctx, b); err != nil {
			t.Fatalf("store: Handle block %d: %v", b.Number, err)
		}
		if err := ledger.Handle(ctx, b); err != nil {
			t.Fatalf("ledger: Handle block %d: %v", b.Number, err)
		}
	}
	if err := kvs.RevertToBlock(1); err != nil {
		t.Fatalf("store: RevertToBlock(1): %v", err)
	}
	if err := ledger.RevertToBlock(1); err != nil {
		t.Fatalf("ledger: RevertToBlock(1): %v", err)
	}

	// Exactly what getStateFromStore journals for these reads under Fabric-X:
	// the record's version when there is one, nil when the key is absent.
	var reads []blocks.KVRead
	for _, key := range []string{"kept", "fresh"} {
		rec, err := kvs.Get("ns1", key)
		if err != nil {
			t.Fatalf("Get %s: %v", key, err)
		}
		read := blocks.KVRead{Key: key}
		if rec != nil {
			read.Version = &blocks.Version{BlockNum: rec.Version}
		}
		reads = append(reads, read)
	}
	block := blocks.Block{
		Number: 2,
		Transactions: []blocks.Transaction{{
			ID:     "tx2-after-revert",
			Number: 0,
			NsRWS: []blocks.NsReadWriteSet{{
				Namespace: "ns1",
				RWS:       blocks.ReadWriteSet{Reads: reads},
			}},
		}},
	}

	if _, err := fabricx.NewMVCCValidator(ledger, sdk.NoOpLogger{}).Validate(&block); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := block.Transactions[0].Status; got != blocks.StatusCommitted {
		t.Errorf("reads after revert: status = %v (%q), want %v; reads %+v",
			got, block.Transactions[0].Reason, blocks.StatusCommitted, reads)
	}
}

// TestRevertibleLightKVS_RevertToBlock_NoOp reverting to the current block is a
// successful no-op.
func TestRevertibleLightKVS_RevertToBlock_NoOp(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(2))

	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v1"), BlockNum: 1, TxNum: 0, TxID: "tx1"},
	}); err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	if err := kvs.RevertToBlock(1); err != nil {
		t.Fatalf("RevertToBlock to current block should be a no-op, got error: %v", err)
	}
}

// TestRevertibleLightKVS_RevertToBlock_NotFound reverting to an unknown block errors.
func TestRevertibleLightKVS_RevertToBlock_NotFound(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(2))

	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v1"), BlockNum: 1, TxNum: 0, TxID: "tx1"},
	}); err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	if err := kvs.RevertToBlock(99); err == nil {
		t.Error("expected error reverting to a block never seen, got nil")
	}
}

// TestRevertibleLightKVS_RevertToBlock_SkipsEmptyBlocks is the revert-path twin of
// TestRevertibleLightKVS_SnapshotAt_SkipsEmptyBlocks: an empty block never calls
// update, so it never gets a history entry, but evm_revert to that exact block
// number must still succeed by falling back to the nearest older snapshot.
func TestRevertibleLightKVS_RevertToBlock_SkipsEmptyBlocks(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(8))

	// Blocks 1 and 5 wrote; 2-4 were empty (no update, so no history entry).
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v1"), BlockNum: 1, TxNum: 0, TxID: "tx1"},
	}); err != nil {
		t.Fatalf("Update block 1: %v", err)
	}
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v5"), BlockNum: 5, TxNum: 0, TxID: "tx5"},
	}); err != nil {
		t.Fatalf("Update block 5: %v", err)
	}

	// Revert to block 3: no exact entry, but state hasn't changed since block 1.
	if err := kvs.RevertToBlock(3); err != nil {
		t.Fatalf("RevertToBlock(3) should fall back to the nearest older snapshot, got error: %v", err)
	}

	blockNum, err := kvs.BlockNumber(t.Context())
	if err != nil {
		t.Fatalf("BlockNumber failed: %v", err)
	}
	if blockNum != 3 {
		t.Errorf("expected reported block number 3 after revert, got %d", blockNum)
	}

	reader, err := kvs.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	defer reader.Close()

	rec, err := reader.Get("ns1", "key1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if rec == nil || string(rec.Value) != "v1" {
		t.Errorf("expected key1='v1' after revert to empty block 3, got %+v", rec)
	}
}

// TestRevertibleLightKVS_RevertThenContinue verifies that after a revert the store
// can keep accepting new blocks — the core interactive-testnode usage pattern.
func TestRevertibleLightKVS_RevertThenContinue(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))

	for i, val := range []string{"v1", "v2", "v3"} {
		if err := kvs.update([]KeyValueVersion{
			{Key: "ns1:key1", Value: []byte(val), BlockNum: uint64(i + 1), TxNum: 0, TxID: "tx"},
		}); err != nil {
			t.Fatalf("Update block %d failed: %v", i+1, err)
		}
	}

	if err := kvs.RevertToBlock(1); err != nil {
		t.Fatalf("RevertToBlock(1) failed: %v", err)
	}

	// Continue committing after the revert point.
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v1-continued"), BlockNum: 5, TxNum: 0, TxID: "tx5"},
	}); err != nil {
		t.Fatalf("Update after revert failed: %v", err)
	}

	reader, err := kvs.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	defer reader.Close()

	record, err := reader.Get("ns1", "key1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if record == nil || string(record.Value) != "v1-continued" {
		t.Errorf("expected 'v1-continued' after revert+continue, got %+v", record)
	}
}

// TestRevertibleLightKVS_SnapshotAt_SkipsEmptyBlocks ensures historical reads
// find state when Fabric block numbers advance without an update for empty blocks
// (hop-by-distance lookup used to miss those snapshots).
func TestRevertibleLightKVS_SnapshotAt_SkipsEmptyBlocks(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(8))

	// Blocks 1 and 5 wrote; 2–4 were empty (no update).
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v1"), BlockNum: 1, TxNum: 0, TxID: "tx1"},
	}); err != nil {
		t.Fatalf("Update block 1: %v", err)
	}
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v5"), BlockNum: 5, TxNum: 0, TxID: "tx5"},
	}); err != nil {
		t.Fatalf("Update block 5: %v", err)
	}

	// Read as-of block 3: no entry for 3, but state is still v1 from block 1.
	reader, err := kvs.SnapshotAt(t.Context(), 3)
	if err != nil {
		t.Fatalf("SnapshotAt(3): %v", err)
	}
	defer reader.Close()

	rec, err := reader.Get("ns1", "key1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if rec == nil || string(rec.Value) != "v1" {
		t.Fatalf("expected key1=v1 at block 3, got %+v", rec)
	}

	// Exact match at block 1 still works.
	r1, err := kvs.SnapshotAt(t.Context(), 1)
	if err != nil {
		t.Fatalf("SnapshotAt(1): %v", err)
	}
	defer r1.Close()
	rec1, err := r1.Get("ns1", "key1")
	if err != nil {
		t.Fatalf("Get at 1: %v", err)
	}
	if rec1 == nil || string(rec1.Value) != "v1" {
		t.Fatalf("expected key1=v1 at block 1, got %+v", rec1)
	}

	// At or past current returns latest (v5).
	rLatest, err := kvs.SnapshotAt(t.Context(), 5)
	if err != nil {
		t.Fatalf("SnapshotAt(5): %v", err)
	}
	defer rLatest.Close()
	recLatest, err := rLatest.Get("ns1", "key1")
	if err != nil {
		t.Fatalf("Get latest: %v", err)
	}
	if recLatest == nil || string(recLatest.Value) != "v5" {
		t.Fatalf("expected key1=v5 at block 5, got %+v", recLatest)
	}
}

// TestRevertibleLightKVS_SnapshotAt_NotFound covers the error path when no
// preserved snapshot is at or before the requested block (e.g. history slots
// cleared while current has already advanced).
func TestRevertibleLightKVS_SnapshotAt_NotFound(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))

	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:key1", Value: []byte("v10"), BlockNum: 10, TxNum: 0, TxID: "tx10"},
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// Drop the only history entry (pre-update empty snapshot) so nothing
	// older than current remains.
	kvs.History[0].Store(nil)

	if _, err := kvs.SnapshotAt(t.Context(), 3); err == nil {
		t.Fatal("expected error when no history exists at or before block 3")
	}
}

// TestRevertibleLightKVS_HistoryFullForgetsOldest verifies a full history
// window drops its oldest snapshot instead of panicking, and that reads and
// reverts to a forgotten block error while recent ones still work.
func TestRevertibleLightKVS_HistoryFullForgetsOldest(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(2))
	ctx := t.Context()

	for i := uint64(1); i <= 5; i++ {
		if err := kvs.Handle(ctx, mkBlock(i, 0, "tx", true, "ns1",
			blocks.KVWrite{Key: "k", Value: []byte{byte(i)}})); err != nil {
			t.Fatalf("Handle block %d: %v", i, err)
		}
	}

	// History holds the snapshots of blocks 3 and 4; current is 5.
	for _, bn := range []uint64{1, 2} {
		if _, err := kvs.SnapshotAt(t.Context(), bn); err == nil {
			t.Errorf("SnapshotAt(%d): expected error for forgotten block, got nil", bn)
		}
	}
	for _, bn := range []uint64{3, 4, 5} {
		r, err := kvs.SnapshotAt(t.Context(), bn)
		if err != nil {
			t.Fatalf("SnapshotAt(%d): %v", bn, err)
		}
		rec, err := r.Get("ns1", "k")
		r.Close()
		if err != nil || rec == nil || rec.Value[0] != byte(bn) {
			t.Errorf("as of block %d: expected value %d, got %+v (err %v)", bn, bn, rec, err)
		}
	}

	if err := kvs.RevertToBlock(2); err == nil {
		t.Error("RevertToBlock(2): expected error for forgotten block, got nil")
	}
	if n, _ := kvs.BlockNumber(ctx); n != 5 {
		t.Errorf("failed revert must not move height: expected 5, got %d", n)
	}
}

// TestRevertibleLightKVS_RevertAfterForgetThenContinue reverts into a window
// that has already dropped entries, then commits past its size again.
func TestRevertibleLightKVS_RevertAfterForgetThenContinue(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(2))
	ctx := t.Context()

	for i := uint64(1); i <= 5; i++ {
		if err := kvs.Handle(ctx, mkBlock(i, 0, "tx", true, "ns1",
			blocks.KVWrite{Key: "k", Value: []byte{byte(i)}})); err != nil {
			t.Fatalf("Handle block %d: %v", i, err)
		}
	}

	if err := kvs.RevertToBlock(3); err != nil {
		t.Fatalf("RevertToBlock(3): %v", err)
	}
	if rec, _ := kvs.Get("ns1", "k"); rec == nil || rec.Value[0] != 3 {
		t.Fatalf("after revert to 3: expected value 3, got %+v", rec)
	}

	for i := uint64(4); i <= 8; i++ {
		if err := kvs.Handle(ctx, mkBlock(i, 0, "tx", true, "ns1",
			blocks.KVWrite{Key: "k", Value: []byte{byte(10 + i)}})); err != nil {
			t.Fatalf("Handle block %d after revert: %v", i, err)
		}
	}

	if err := kvs.RevertToBlock(7); err != nil {
		t.Fatalf("RevertToBlock(7): %v", err)
	}
	if rec, _ := kvs.Get("ns1", "k"); rec == nil || rec.Value[0] != 17 {
		t.Errorf("after revert to 7: expected value 17, got %+v", rec)
	}
}

// TestRevertibleLightKVS_RevertToBlock_DuplicateBlockNumber pins which snapshot
// wins when several carry the same block number.
//
// The testnode used to reach this on every startup: its account funding was
// handed to Handle with the *current* height rather than an advanced one, so
// block 0 ended up in history twice — empty, then funded. History is
// oldest-first, so resolving a revert by first match returned the state from
// before the funding and every test account read back at zero.
func TestRevertibleLightKVS_RevertToBlock_DuplicateBlockNumber(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))

	// Two writes both labelled block 0, the way startup funding lands on top of
	// the initial state.
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:balance", Value: []byte("empty"), BlockNum: 0, TxNum: 0, TxID: "genesis"},
	}); err != nil {
		t.Fatalf("Update genesis failed: %v", err)
	}
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:balance", Value: []byte("funded"), BlockNum: 0, TxNum: 0, TxID: "funding"},
	}); err != nil {
		t.Fatalf("Update funding failed: %v", err)
	}

	// Then a real block, so the revert has to come out of history rather than
	// being a no-op against current.
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:balance", Value: []byte("spent"), BlockNum: 1, TxNum: 0, TxID: "tx1"},
	}); err != nil {
		t.Fatalf("Update block 1 failed: %v", err)
	}

	if err := kvs.RevertToBlock(0); err != nil {
		t.Fatalf("RevertToBlock(0) failed: %v", err)
	}

	reader, err := kvs.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	defer reader.Close()

	rec, err := reader.Get("ns1", "balance")
	if err != nil {
		t.Fatalf("Get balance failed: %v", err)
	}
	if rec == nil || string(rec.Value) != "funded" {
		t.Errorf("revert to block 0 should restore the last state written at block 0 (%q), got %+v", "funded", rec)
	}
}

// TestRevertibleLightKVS_SnapshotAt_DuplicateBlockNumber is the read-path twin
// of the above: an as-of-block-0 read must see the same state a revert to block
// 0 restores, not the earlier snapshot that shares the number.
func TestRevertibleLightKVS_SnapshotAt_DuplicateBlockNumber(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))

	for _, w := range []struct{ value, txID string }{{"empty", "genesis"}, {"funded", "funding"}} {
		if err := kvs.update([]KeyValueVersion{
			{Key: "ns1:balance", Value: []byte(w.value), BlockNum: 0, TxNum: 0, TxID: w.txID},
		}); err != nil {
			t.Fatalf("Update %s failed: %v", w.txID, err)
		}
	}
	if err := kvs.update([]KeyValueVersion{
		{Key: "ns1:balance", Value: []byte("spent"), BlockNum: 1, TxNum: 0, TxID: "tx1"},
	}); err != nil {
		t.Fatalf("Update block 1 failed: %v", err)
	}

	reader, err := kvs.SnapshotAt(t.Context(), 0)
	if err != nil {
		t.Fatalf("SnapshotAt(0) failed: %v", err)
	}
	defer reader.Close()

	rec, err := reader.Get("ns1", "balance")
	if err != nil {
		t.Fatalf("Get balance failed: %v", err)
	}
	if rec == nil || string(rec.Value) != "funded" {
		t.Errorf("reading at block 0 should see the last state written at block 0 (%q), got %+v", "funded", rec)
	}
}

// TestRevertibleLightKVS_Handle_EmptyBlockAdvancesHeight verifies a block with
// no writes still advances height when delivered through Handle. update alone
// cannot express this (it derives the block number from the batch's first
// entry), which is why Handle passes it explicitly.
func TestRevertibleLightKVS_Handle_EmptyBlockAdvancesHeight(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))
	ctx := t.Context()

	if err := kvs.Handle(ctx, mkBlock(1, 0, "tx1", true, "ns1",
		blocks.KVWrite{Key: "k", Value: []byte("v1")})); err != nil {
		t.Fatalf("Handle block 1: %v", err)
	}
	if err := kvs.Handle(ctx, blocks.Block{Number: 2, Transactions: nil}); err != nil {
		t.Fatalf("Handle empty block 2: %v", err)
	}

	if n, err := kvs.BlockNumber(ctx); err != nil || n != 2 {
		t.Errorf("expected height 2 after empty block, got %d (err %v)", n, err)
	}
}

// TestRevertibleLightKVS_Handle_ReplayIsNoOp mirrors LightKVS's own replay
// guard: re-delivering an already-applied block with identical content is a
// no-op, and with differing content is a loud error — in both cases without
// bumping versions again.
func TestRevertibleLightKVS_Handle_ReplayIsNoOp(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))
	ctx := t.Context()

	if err := kvs.Handle(ctx, mkBlock(1, 0, "tx1", true, "ns1",
		blocks.KVWrite{Key: "k", Value: []byte("v1")})); err != nil {
		t.Fatalf("Handle block 1: %v", err)
	}

	if err := kvs.Handle(ctx, mkBlock(1, 0, "tx1", true, "ns1",
		blocks.KVWrite{Key: "k", Value: []byte("v1")})); err != nil {
		t.Fatalf("Handle identical replay of block 1: %v", err)
	}
	if rec := kvs.Current.Load().Data["ns1:k"]; rec == nil || string(rec.Value) != "v1" || rec.Version != 0 {
		t.Errorf("identical replay changed state: expected v1 version 0, got %+v", rec)
	}

	if err := kvs.Handle(ctx, mkBlock(1, 0, "tx1-replay", true, "ns1",
		blocks.KVWrite{Key: "k", Value: []byte("v2")})); err == nil {
		t.Fatal("Handle differing replay of block 1: expected error, got nil")
	}
	if rec := kvs.Current.Load().Data["ns1:k"]; rec == nil || string(rec.Value) != "v1" || rec.Version != 0 {
		t.Errorf("differing replay changed state: expected v1 version 0, got %+v", rec)
	}
}

// TestRevertibleLightKVS_Handle_SnapshotAtFindsHistory verifies that blocks
// delivered via Handle are findable through SnapshotAt within the history
// window — the read side of the bug this type's Handle override closes: a
// LightKVS.applyBlock-driven ring wrap and a SnapshotAt scan bounded by
// NextIndex used to disagree about which slots held valid data.
func TestRevertibleLightKVS_Handle_SnapshotAtFindsHistory(t *testing.T) {
	kvs := NewRevertibleLightKVS(NewLightKVS(4))
	ctx := t.Context()

	for i := uint64(1); i <= 3; i++ {
		if err := kvs.Handle(ctx, mkBlock(i, 0, "tx", true, "ns1",
			blocks.KVWrite{Key: "k", Value: []byte{byte(i)}})); err != nil {
			t.Fatalf("Handle block %d: %v", i, err)
		}
	}

	for i := uint64(1); i <= 3; i++ {
		bn := i
		reader, err := kvs.SnapshotAt(t.Context(), bn)
		if err != nil {
			t.Fatalf("SnapshotAt(%d): %v", i, err)
		}
		rec, err := reader.Get("ns1", "k")
		reader.Close()
		if err != nil {
			t.Fatalf("Get at block %d: %v", i, err)
		}
		if rec == nil || rec.Value[0] != byte(i) {
			t.Errorf("as of block %d: expected value %d, got %+v", i, i, rec)
		}
	}
}
