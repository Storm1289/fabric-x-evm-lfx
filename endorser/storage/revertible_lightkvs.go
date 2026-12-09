/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package storage

import (
	"context"
	"fmt"
	"sync"

	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/state"
)

var revertLogger = flogging.MustGetLogger("endorser.storage.revertible_lightkvs")

// Revertible is implemented by KVS backends that support interactive rollback to a
// previously committed block — e.g. the Hardhat evm_revert RPC on a single-node
// testnode.
type Revertible interface {
	BlockNumber(ctx context.Context) (uint64, error)
	RevertToBlock(blockNumber uint64) error
}

// RevertibleLightKVS extends LightKVS with snapshot/revert support for interactive
// use (Hardhat's evm_snapshot/evm_revert on a testnode). It embeds the base LightKVS
// and switches its history from a wrapping ring buffer to an oldest-first list. It
// can be rewound to any point in its bounded window; once the window is full the
// oldest snapshot is forgotten, and reads or reverts to it return an error.
//
// Revert it only together with the ledger that validates its read sets, to the
// same block (testimpl.EvmAPI.Revert does both). RevertToBlock rolls versions
// back, so against a ledger that keeps them, every read of a reverted key is an
// MVCC conflict. A real committer never rolls back; this store is for the
// testnode only.
type RevertibleLightKVS struct {
	*LightKVS

	// mu guards History: a shift on a full window must not race a scan.
	mu sync.Mutex
}

// NewRevertibleLightKVS wraps an existing LightKVS with revert support.
// The lightKVS parameter must not be nil.
// Resets NextIndex to 0 so this type's ring starts fresh regardless of
// lightKVS's prior use.
func NewRevertibleLightKVS(lightKVS *LightKVS) *RevertibleLightKVS {
	lightKVS.NextIndex.Store(0)
	return &RevertibleLightKVS{
		LightKVS: lightKVS,
	}
}

// Snapshot implements state.Snapshotter, overriding the promoted LightKVS method.
func (kvs *RevertibleLightKVS) Snapshot(context.Context) (state.Snapshot, error) {
	return kvs.newSnapshot(nil)
}

// SnapshotAt implements state.Snapshotter, overriding the promoted LightKVS method
// so historical reads get this type's nearest-older fallback.
func (kvs *RevertibleLightKVS) SnapshotAt(_ context.Context, block uint64) (state.Snapshot, error) {
	return kvs.newSnapshot(&block)
}

// newSnapshot starts a new read transaction and returns a Reader for the specified block number.
// nil means latest; a non-nil value is that exact height (including 0 for genesis).
//
// Historical lookups search history by block number (exact match, else the latest
// preserved snapshot at or before the request). Hop-by-distance is wrong when
// empty blocks leave no Update entry: Fabric block numbers then skip, and a
// distance-based index misses snapshots that are still in the ring.
// Readers must call Close() when done to allow garbage collection of old snapshots.
func (kvs *RevertibleLightKVS) newSnapshot(blockNumber *uint64) (state.Snapshot, error) {
	current := kvs.Current.Load()

	if blockNumber == nil {
		revertLogger.Debugf("RevertibleLightKVS.newSnapshot() returning current snapshot: requested=latest returned=%d",
			current.BlockNumber)
		return &Reader{Snapshot: current}, nil
	}

	bn := *blockNumber
	if bn >= current.BlockNumber {
		revertLogger.Debugf("RevertibleLightKVS.newSnapshot() returning current snapshot: requested=%d returned=%d",
			bn, current.BlockNumber)
		return &Reader{Snapshot: current}, nil
	}

	// Exact match on a preserved snapshot, else the nearest older one (state is
	// unchanged across empty blocks that never called Update). Keep the LAST exact
	// match in a block.
	kvs.mu.Lock()
	defer kvs.mu.Unlock()
	var exact, best *Snapshot
	for i := range kvs.History {
		snap := kvs.History[i].Load()
		if snap == nil {
			continue
		}
		if snap.BlockNumber == bn {
			exact = snap
			continue
		}
		if snap.BlockNumber < bn && (best == nil || snap.BlockNumber > best.BlockNumber) {
			best = snap
		}
	}
	if exact != nil {
		revertLogger.Debugf("RevertibleLightKVS.newSnapshot() exact history hit: requested=%d", bn)
		return &Reader{Snapshot: exact}, nil
	}
	if best != nil {
		revertLogger.Debugf("RevertibleLightKVS.newSnapshot() nearest history hit: requested=%d returned=%d",
			bn, best.BlockNumber)
		return &Reader{Snapshot: best}, nil
	}

	err := fmt.Errorf("%w: block %d", state.ErrHistoryUnavailable, bn)
	revertLogger.Debugf("RevertibleLightKVS.newSnapshot() returning error: requested=%d current=%d err=%v",
		bn, current.BlockNumber, err)
	return nil, err
}

// Get overrides the promoted LightKVS.Get so it resolves through this type's
// own newSnapshot (with its older-snapshot fallback) instead of LightKVS's
// exact-match-only one.
func (kvs *RevertibleLightKVS) Get(namespace, key string) (*blocks.WriteRecord, error) {
	r, err := kvs.newSnapshot(nil)
	if err != nil {
		return nil, err
	}
	defer r.Close()

	return r.Get(namespace, key)
}

// Handle overrides the promoted LightKVS.Handle so synchronizer-delivered
// blocks get the oldest-first history RevertToBlock relies on — LightKVS.Handle
// instead wraps the ring buffer, breaking that order.
//
// The replay guard itself mirrors LightKVS.Handle exactly: older blocks are
// skipped unverified, and a tip redelivery goes through verifyReplay.
func (kvs *RevertibleLightKVS) Handle(ctx context.Context, b blocks.Block) error {
	revertLogger.Debugf("RevertibleLightKVS.Handle() block=%d txs=%d", b.Number, len(b.Transactions))
	current := kvs.Current.Load()
	if !current.Placeholder && b.Number < current.BlockNumber {
		revertLogger.Debugf("RevertibleLightKVS.Handle() block=%d skipped (current=%d)", b.Number, current.BlockNumber)
		return nil
	}

	var updates []KeyValueVersion
	for _, tx := range b.Transactions {
		if !tx.Valid() {
			revertLogger.Warnf("RevertibleLightKVS.Handle() block=%d txID=%s fabric-invalid status=%s reason=%q", b.Number, tx.ID, tx.Status, tx.Reason)
		}
		collectWrites(&updates, tx.NsRWS, b.Number, uint64(tx.Number), tx.ID, tx.Valid())
	}

	if !current.Placeholder && b.Number == current.BlockNumber {
		if err := verifyReplay(current, updates); err != nil {
			revertLogger.Warnf("RevertibleLightKVS.Handle() block=%d replay mismatch: %v", b.Number, err)
			return err
		}
		return nil
	}

	if err := kvs.applyBlockSequential(b.Number, updates); err != nil {
		revertLogger.Warnf("RevertibleLightKVS.Handle() block=%d apply error: %v", b.Number, err)
		return err
	}
	return nil
}

// applyBlockSequential computes a new snapshot at blockNum from updates,
// using the same per-key version computation as LightKVS.applyBlock, but
// appends to history in order instead of wrapping, dropping the oldest entry
// once the window is full.
func (kvs *RevertibleLightKVS) applyBlockSequential(blockNum uint64, updates []KeyValueVersion) error {
	kvs.mu.Lock()
	defer kvs.mu.Unlock()

	// Load current snapshot
	oldSnapshot := kvs.Current.Load()

	newSnapshot := &Snapshot{
		BlockNumber: blockNum,
		Data:        applyUpdates(oldSnapshot.Data, updates),
	}

	// Append to history, oldest first
	count := int(kvs.NextIndex.Load())
	if len(kvs.History) > 0 {
		if count == len(kvs.History) { // full: forget the oldest
			for i := 1; i < count; i++ {
				kvs.History[i-1].Store(kvs.History[i].Load())
			}
			count--
		}
		kvs.History[count].Store(oldSnapshot)
		kvs.NextIndex.Store(uint32(count + 1))
	}

	// Atomically swap in the new snapshot
	kvs.Current.Store(newSnapshot)

	return nil
}

// RevertToBlock rewinds the current state to a block number from history:
// values and versions both come back as they were at that block, and keys first
// written after it are gone. Only for fabrictest: a real committer never rolls back.
//
// If the requested block number matches the current snapshot, it's a no-op and returns success.
// Like newSnapshot, falls back to the nearest older snapshot when there's no exact
// match: an empty block never calls Update, so it never gets a history entry, but
// state is unchanged since the last one that did. Returns an error only when no
// snapshot at or before the requested block number exists in history or current.
func (kvs *RevertibleLightKVS) RevertToBlock(blockNumber uint64) error {
	revertLogger.Debugf("RevertibleLightKVS.RevertToBlock() called with blockNumber=%d", blockNumber)

	kvs.mu.Lock()
	defer kvs.mu.Unlock()

	// Check if the requested block is already the current snapshot (no-op)
	currentSnapshot := kvs.Current.Load()
	revertLogger.Debugf("RevertibleLightKVS.RevertToBlock() current block number: %d", currentSnapshot.BlockNumber)

	if currentSnapshot.BlockNumber == blockNumber {
		// Already at this block - no-op, return success
		revertLogger.Debugf("RevertibleLightKVS.RevertToBlock() already at block %d, no-op", blockNumber)
		return nil
	}

	// Log available history snapshots
	availableBlocks := []uint64{}
	for i := range kvs.History {
		snapshot := kvs.History[i].Load()
		if snapshot != nil {
			availableBlocks = append(availableBlocks, snapshot.BlockNumber)
		}
	}
	revertLogger.Debugf("RevertibleLightKVS.RevertToBlock() searching history snapshots: %v", availableBlocks)

	// Search history for the requested block number, keeping the LAST match
	// rather than the first, in case a block number appears twice. Also track the nearest older snapshot as a fallback (see newSnapshot):
	// an empty block leaves no exact entry to find.
	var targetSnapshot, bestSnapshot *Snapshot
	targetIndex, bestIndex := -1, -1
	for i := range kvs.History {
		snapshot := kvs.History[i].Load()
		if snapshot == nil {
			continue
		}
		if snapshot.BlockNumber == blockNumber {
			targetSnapshot = snapshot
			targetIndex = i
			continue
		}
		if snapshot.BlockNumber < blockNumber && (bestSnapshot == nil || snapshot.BlockNumber > bestSnapshot.BlockNumber) {
			bestSnapshot = snapshot
			bestIndex = i
		}
	}

	// Only fall back for a target in the past.
	if targetSnapshot == nil && blockNumber < currentSnapshot.BlockNumber {
		targetSnapshot, targetIndex = bestSnapshot, bestIndex
	}

	if targetSnapshot == nil {
		// No matching or older snapshot found
		revertLogger.Debugf("RevertibleLightKVS.RevertToBlock() snapshot not found for block %d", blockNumber)
		return fmt.Errorf("cannot revert: snapshot not found for block number %d", blockNumber)
	}

	revertLogger.Debugf("RevertibleLightKVS.RevertToBlock() found target snapshot at block %d (requested %d)", targetSnapshot.BlockNumber, blockNumber)

	// Snapshots are never mutated after they are stored, so the target's data
	// can be shared as is.
	reverted := &Snapshot{
		BlockNumber: blockNumber,
		Data:        targetSnapshot.Data,
	}

	kvs.Current.Store(reverted)

	// Drop all future snapshots after the revert point, but keep the past snapshots.
	count := int(kvs.NextIndex.Load())
	if targetIndex >= 0 {
		for i := targetIndex; i < count; i++ {
			kvs.History[i].Store(nil)
		}
		kvs.NextIndex.Store(uint32(targetIndex))
	}

	revertLogger.Debugf("RevertibleLightKVS.RevertToBlock() successfully reverted to block %d and trimmed future history", blockNumber)
	return nil
}
