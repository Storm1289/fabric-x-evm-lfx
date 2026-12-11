/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package core

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	fxcommon "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-evm/gateway/config"
	"github.com/hyperledger/fabric-x-evm/gateway/domain"
)

// keyedEndorser endorses each transaction with the keys it was told that
// transaction touches, which is what decides whether two of them clash.
type keyedEndorser struct {
	t    *testing.T
	mu   sync.Mutex
	keys map[common.Hash][]string
	err  error
	n    int
}

func newKeyedEndorser(t *testing.T) *keyedEndorser {
	return &keyedEndorser{t: t, keys: make(map[common.Hash][]string)}
}

func (e *keyedEndorser) touches(tx *types.Transaction, keys ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.keys[tx.Hash()] = keys
}

func (e *keyedEndorser) failWith(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.err = err
}

func (e *keyedEndorser) calls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.n
}

func (e *keyedEndorser) ExecuteTransaction(_ context.Context, tx *types.Transaction) (sdk.Endorsement, error) {
	e.mu.Lock()
	e.n++
	err, keys := e.err, e.keys[tx.Hash()]
	e.mu.Unlock()

	if err != nil {
		return sdk.Endorsement{}, err
	}
	if len(keys) == 0 {
		keys = []string{tx.Hash().Hex()} // unique, so it clashes with nothing
	}
	return endorsementFor(fabricxPayload(e.t, keys...)), nil
}

func newDepQueue(t *testing.T) (*DepGraphQueue, *keyedEndorser) {
	t.Helper()
	return newDepQueueWith(t, nil)
}

// newDepQueueWith is newDepQueue with the configuration spelled out, which is
// what lets a test decide which transactions share a batch.
func newDepQueueWith(t *testing.T, cfg *config.DepGraphQueue) (*DepGraphQueue, *keyedEndorser) {
	t.Helper()
	e := newKeyedEndorser(t)
	q := NewDepGraphQueue(cfg)
	q.Bind(e)
	t.Cleanup(q.Close)
	return q, e
}

// pinnedBatches fixes what the manager sees as one batch, which is what decides
// the forests it builds and so has to be pinned rather than left to timing.
//
// Two settings together do it. A batch is sent once size transactions have been
// endorsed and never on a timeout, so a batch holds exactly the transactions the
// test put in it. And a single endorse worker endorses them one after another,
// so the batch keeps the order they were enqueued in, which is in turn the order
// the manager's topological sort resolves a chain of clashes into.
func pinnedBatches(size int) *config.DepGraphQueue {
	return &config.DepGraphQueue{
		EndorseWorkers: 1,
		BatchThreshold: size,
		BatchTimeout:   time.Hour,
	}
}

func txWithNonce(n uint64) *types.Transaction {
	return types.NewTx(&types.LegacyTx{Nonce: n, Gas: 21000, GasPrice: big.NewInt(0)})
}

// readyCount is how many transactions the manager has released but no worker
// has taken, read without consuming one.
func readyCount(q *DepGraphQueue) int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.ready)
}

func requireReady(t *testing.T, q *DepGraphQueue, want int) {
	t.Helper()
	require.Eventually(t, func() bool { return readyCount(q) == want }, 2*time.Second, 5*time.Millisecond,
		"expected %d ready, got %d", want, readyCount(q))
}

// dequeueHash takes the next ready transaction and returns its hash.
func dequeueHash(t *testing.T, q *DepGraphQueue) common.Hash {
	t.Helper()
	got, ok := q.Dequeue()
	require.True(t, ok)
	return got.Hash()
}

// blockWith builds a committed block carrying the given transactions.
//
// Every transaction gets a Fabric tx id, because a real block always carries one
// and DepGraphQueue.Handle treats an empty one as a broken block path. The value
// stands for "whatever attempt the committer reported", distinct per transaction
// and deliberately unlike an Ethereum hash so the two cannot be confused; a test
// that cares which attempt a conflict belongs to sets it explicitly instead (see
// mvccConflictBlockForAttempt).
func blockWith(status uint8, txs ...*types.Transaction) *domain.Block {
	b := &domain.Block{}
	for _, tx := range txs {
		h := tx.Hash()
		b.Transactions = append(b.Transactions, domain.Transaction{
			TxHash:     h.Bytes(),
			Status:     status,
			FabricTxID: "committed-attempt-for-" + h.Hex(),
		})
	}
	return b
}

// A transaction clashing with nothing goes straight through.
func TestDepGraphQueue_ClashFreePassesThrough(t *testing.T) {
	q, _ := newDepQueue(t)
	tx := txWithNonce(1)

	q.Enqueue(tx)
	requireReady(t, q, 1)

	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, tx.Hash(), got.Hash())
}

// The whole point: a second transaction on the same key waits until the first
// commits, so the two are never in flight together.
func TestDepGraphQueue_ClashingHeldUntilHandle(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	q.Enqueue(second)
	require.Never(t, func() bool { return readyCount(q) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"the clashing transaction must not be released while the first is in flight")

	require.NoError(t, q.Handle(context.Background(), blockWith(1, first)))
	requireReady(t, q, 1)

	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, second.Hash(), got.Hash())
}

// Transactions on different keys do not wait for each other.
func TestDepGraphQueue_NonClashingBothRelease(t *testing.T) {
	q, e := newDepQueue(t)
	a, b := txWithNonce(1), txWithNonce(2)
	e.touches(a, "alice")
	e.touches(b, "bob")

	q.Enqueue(a)
	q.Enqueue(b)
	requireReady(t, q, 2)
}

// A rejected transaction is no longer in flight either, so whatever waited on it
// has to be released. Holding it back would strand the dependent forever.
func TestDepGraphQueue_RejectedBlockerStillReleases(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	q.Enqueue(second)
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	// Status 0: committed but MVCC-invalid.
	require.NoError(t, q.Handle(context.Background(), blockWith(0, first)))
	requireReady(t, q, 1)
}

// A submission that never reaches a block still has to release its dependents,
// which is what Complete does outside the commit path.
func TestDepGraphQueue_CompleteReleasesDependents(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	q.Enqueue(second)
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	q.Complete(first.Hash()) // submission failed, it will never commit
	requireReady(t, q, 1)
}

func TestDepGraphQueue_IsPendingAndInFlight(t *testing.T) {
	q, _ := newDepQueue(t)
	tx := txWithNonce(1)

	require.Nil(t, q.IsPending(tx.Hash()))
	require.Zero(t, q.InFlight())

	q.Enqueue(tx)
	require.NotNil(t, q.IsPending(tx.Hash()))
	require.Equal(t, 1, q.InFlight())

	q.Complete(tx.Hash())
	require.Nil(t, q.IsPending(tx.Hash()))
	require.Zero(t, q.InFlight())
}

func TestDepGraphQueue_CompleteUnknownHashIsNoop(t *testing.T) {
	q, _ := newDepQueue(t)
	require.NotPanics(t, func() { q.Complete(common.HexToHash("0xdeadbeef")) })
}

// A block can carry transactions this gateway never submitted.
func TestDepGraphQueue_HandleIgnoresUnknownTransactions(t *testing.T) {
	q, _ := newDepQueue(t)
	require.NoError(t, q.Handle(context.Background(), blockWith(1, txWithNonce(99))))
}

func TestDepGraphQueue_HandleEmptyBlock(t *testing.T) {
	q, _ := newDepQueue(t)
	require.NoError(t, q.Handle(context.Background(), &domain.Block{}))
}

func TestDepGraphQueue_CloseUnblocksDequeue(t *testing.T) {
	q, _ := newDepQueue(t)

	done := make(chan bool, 1)
	go func() { _, ok := q.Dequeue(); done <- ok }()

	time.Sleep(50 * time.Millisecond) // let it block
	q.Close()

	select {
	case ok := <-done:
		require.False(t, ok, "Dequeue must report the queue closed")
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not wake Dequeue")
	}
}

// Enqueue has no error return, so a failed endorsement is dropped rather than
// reported. It must not stay tracked, or InFlight never reaches zero.
func TestDepGraphQueue_EndorsementFailureDropsTransaction(t *testing.T) {
	q, e := newDepQueue(t)
	e.failWith(errors.New("endorser down"))

	tx := txWithNonce(1)
	q.Enqueue(tx)

	require.Eventually(t, func() bool { return q.InFlight() == 0 }, 2*time.Second, 5*time.Millisecond,
		"a transaction that could not be endorsed must not stay tracked")
	require.Zero(t, readyCount(q))
}

func TestDepGraphQueue_DuplicateEnqueueRejected(t *testing.T) {
	q, e := newDepQueue(t)
	tx := txWithNonce(1)

	require.NoError(t, q.Enqueue(tx))
	require.ErrorIs(t, q.Enqueue(tx), domain.ErrTransactionAlreadyPending)
	requireReady(t, q, 1)

	require.Equal(t, 1, q.InFlight())
	require.Equal(t, 1, e.calls(), "the duplicate must not be endorsed again")
}

// Batch ids start at 1: the constructor spins on CompareAndSwap(id-1, id)
// against a zero-valued atomic, so a batch numbered 0 is never released. If the
// batcher ever numbered from 0, nothing would come back at all.
func TestDepGraphQueue_BatchesAreReleased(t *testing.T) {
	q, _ := newDepQueue(t)

	q.Enqueue(txWithNonce(1))
	requireReady(t, q, 1)

	q.Enqueue(txWithNonce(2))
	requireReady(t, q, 2)
}

func TestDepGraphQueue_EnqueueAfterCloseIsRejected(t *testing.T) {
	q, _ := newDepQueue(t)
	q.Close()

	require.ErrorIs(t, q.Enqueue(txWithNonce(1)), domain.ErrQueueClosed)
	require.Zero(t, q.InFlight())
}

// Three transactions on one key come out one at a time, each waiting for the
// one before it to commit.
//
// The batching is pinned to one transaction per batch, which fixes the shape the
// manager builds rather than leaving it to timing: the first batch is emitted on
// its own, and each later arrival finds the first one already in flight, so it
// can only wait for it. The order is then the Enqueue order, because a single
// endorse worker keeps the batches in that order. The case where contenders
// share a batch, and so become one forest, is
// TestDepGraphQueue_OneBatchOfClashesBecomesOneForest.
func TestDepGraphQueue_ChainOfClashesReleasesOneAtATime(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(1))
	txs := []*types.Transaction{txWithNonce(1), txWithNonce(2), txWithNonce(3)}
	for _, tx := range txs {
		e.touches(tx, "balance")
		require.NoError(t, q.Enqueue(tx))
	}

	for i, want := range txs {
		requireReady(t, q, 1)
		require.Never(t, func() bool { return readyCount(q) > 1 }, 150*time.Millisecond, 10*time.Millisecond,
			"only one transaction on a contended key may be in flight")

		require.Equal(t, want.Hash(), dequeueHash(t, q), "contender %d must go in Enqueue order", i)
		require.NoError(t, q.Handle(context.Background(), blockWith(1, want)))
	}

	require.Zero(t, q.InFlight(), "every contender must eventually be released")
}

// Transactions on disjoint keys are not serialised by the scheduler.
func TestDepGraphQueue_DisjointKeys(t *testing.T) {
	q, e := newDepQueue(t)
	for i := range 20 {
		tx := txWithNonce(uint64(i))
		e.touches(tx, tx.Hash().Hex())
		q.Enqueue(tx)
	}
	requireReady(t, q, 20)
}

// Many producers and consumers at once, which is how the gateway actually
// drives the queue: workerCount workers dequeue while the nonce gate admits.
func TestDepGraphQueue_ConcurrentProducersAndConsumers(t *testing.T) {
	q, _ := newDepQueue(t)

	const total = 200
	var wg sync.WaitGroup
	for i := range total {
		wg.Go(func() { q.Enqueue(txWithNonce(uint64(i))) })
	}
	wg.Wait()

	seen := make(map[common.Hash]struct{}, total)
	var mu sync.Mutex
	var consumers sync.WaitGroup
	for range 8 {
		consumers.Go(func() {
			for {
				tx, ok := q.Dequeue()
				if !ok {
					return
				}
				mu.Lock()
				seen[tx.Hash()] = struct{}{}
				done := len(seen) == total
				mu.Unlock()
				if done {
					return
				}
			}
		})
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == total
	}, 10*time.Second, 10*time.Millisecond, "every enqueued transaction must come back exactly once")

	q.Close()
	consumers.Wait()
}

// Close twice must not panic: the gateway closes the queue on shutdown and a
// test cleanup may close it again.
func TestDepGraphQueue_CloseIsIdempotent(t *testing.T) {
	q, _ := newDepQueue(t)
	require.NotPanics(t, func() { q.Close(); q.Close() })
}

// Complete twice must not feed the same node back twice, which would corrupt
// the manager's view of what is still in flight.
func TestDepGraphQueue_CompleteTwiceIsSafe(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, _ = q.Dequeue()
	q.Enqueue(second)

	q.Complete(first.Hash())
	q.Complete(first.Hash())
	requireReady(t, q, 1)

	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, second.Hash(), got.Hash())
}

// A full admitted channel is reported to the caller instead of crashing the
// gateway, and the rejected transaction is not left tracked.
func TestDepGraphQueue_AdmittedChannelFullIsRejected(t *testing.T) {
	q := NewDepGraphQueue(nil)
	t.Cleanup(q.Close)
	// Never bound, so nothing drains admitted.
	for i := range defaultChanSize {
		require.NoError(t, q.Enqueue(txWithNonce(uint64(i))))
	}

	overflow := txWithNonce(uint64(defaultChanSize))
	if fxcommon.DebugBuild {
		require.Panics(t, func() { _ = q.Enqueue(overflow) }, "a debug build panics on a full queue")
	} else {
		require.ErrorIs(t, q.Enqueue(overflow), domain.ErrQueueFull)
	}
	require.Nil(t, q.IsPending(overflow.Hash()), "a rejected tx must not stay tracked")
	require.Equal(t, defaultChanSize, q.InFlight())
}

// noRWSetEndorser returns an endorsement with no read-write set in it.
type noRWSetEndorser struct{}

func (noRWSetEndorser) ExecuteTransaction(context.Context, *types.Transaction) (sdk.Endorsement, error) {
	return sdk.Endorsement{}, nil
}

// An endorsement we cannot read drops the transaction instead of crashing the gateway.
func TestDepGraphQueue_UnreadableEndorsementDropsTransaction(t *testing.T) {
	q := NewDepGraphQueue(nil)
	t.Cleanup(q.Close)
	// Not bound, so no endorse worker races the direct call below.
	q.endorser = noRWSetEndorser{}

	tx := txWithNonce(1)
	require.NoError(t, q.Enqueue(tx))

	if fxcommon.DebugBuild {
		require.Panics(t, func() { q.submitToManager(admittedTx{tx: tx}) }, "a debug build panics on an unreadable endorsement")
	} else {
		require.NotPanics(t, func() { q.submitToManager(admittedTx{tx: tx}) })
	}
	require.Nil(t, q.IsPending(tx.Hash()), "an unreadable endorsement must not stay tracked")
	require.Zero(t, len(q.endorsed), "nothing may reach the manager")
}

// releasedNode runs a transaction through the manager and returns its node,
// still held, so the test can hand it to markReady again.
func releasedNode(t *testing.T, q *DepGraphQueue, tx *types.Transaction) dependencygraph.TxNodeBatch {
	t.Helper()
	require.NoError(t, q.Enqueue(tx))
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	q.mu.RLock()
	defer q.mu.RUnlock()
	return dependencygraph.TxNodeBatch{q.tracked[tx.Hash()].node}
}

// A released node the queue no longer tracks still goes back to the manager,
// or whatever waits on it is held forever.
func TestDepGraphQueue_UntrackedReleasedNodeIsHandedBack(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	nodes := releasedNode(t, q, first)
	q.mu.Lock()
	delete(q.tracked, first.Hash())
	q.mu.Unlock()

	require.NoError(t, q.Enqueue(second))
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	q.markReady(asForests(nodes))
	requireReady(t, q, 1)
	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, second.Hash(), got.Hash())
}

// A released node with a ref this queue never issued is handed back too, and
// a debug build panics on it.
func TestDepGraphQueue_UnrecognisedRefIsHandedBack(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	nodes := releasedNode(t, q, first)
	nodes[0].VerifierTx.Ref.TxId = "not-a-tx-hash"

	require.NoError(t, q.Enqueue(second))
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	if fxcommon.DebugBuild {
		require.Panics(t, func() { q.markReady(asForests(nodes)) }, "a debug build panics on an unrecognised ref")
	} else {
		require.NotPanics(t, func() { q.markReady(asForests(nodes)) })
	}
	requireReady(t, q, 1)
	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, second.Hash(), got.Hash())
}

// asForests wraps each node as a forest of one, for the two tests above. They
// hand markReady a node the real manager would never produce — one the queue
// does not track, and one carrying a ref the queue never issued — so they call
// it directly instead of going through the manager. Every other forest test
// builds a real forest with oneForest.
func asForests(nodes dependencygraph.TxNodeBatch) []dependencygraph.TxNodeBatch {
	forests := make([]dependencygraph.TxNodeBatch, len(nodes))
	for i, node := range nodes {
		forests[i] = dependencygraph.TxNodeBatch{node}
	}
	return forests
}

// linkKey is the key a forest member shares with the member after it, which is
// what joins the two into one connected forest. clashKey is a key only one
// member holds, so a transaction pointed at it clashes with that member alone.
func linkKey(member int) string  { return fmt.Sprintf("link-%d", member) }
func clashKey(member int) string { return fmt.Sprintf("clash-%d", member) }

// oneForest makes the manager build txs into a single multi-member forest and
// emit it, which is the shape the forest scheduling exists for. It returns once
// the forest has been emitted and its first member is on the ready list.
//
// The transactions are wired into a chain: each clashes with its neighbours on a
// shared linkKey, so all of them end up in one weakly connected forest, and the
// manager's topological sort resolves that chain into exactly the order they
// were passed in. Each also holds a clashKey of its own that nothing else
// touches, so a later test transaction can be made to clash with one chosen
// member.
//
// The queue must have been built with pinnedBatches(len(txs)): the batch only
// flushes once that many transactions are endorsed, and unless they all arrive
// in the same batch the manager builds several forests instead of one.
func oneForest(t *testing.T, q *DepGraphQueue, e *keyedEndorser, txs ...*types.Transaction) {
	t.Helper()
	require.Greater(t, len(txs), 1, "a forest worth testing has more than one member")

	for i, tx := range txs {
		keys := []string{clashKey(i)}
		if i > 0 {
			keys = append(keys, linkKey(i-1))
		}
		if i < len(txs)-1 {
			keys = append(keys, linkKey(i))
		}
		e.touches(tx, keys...)
	}
	for _, tx := range txs {
		require.NoError(t, q.Enqueue(tx))
	}

	// One member ready means the forest has been emitted, which in turn means
	// the whole batch reached the manager. Anything enqueued after this can only
	// wait for the forest rather than be merged into it.
	requireReady(t, q, 1)
}

// parkedForest is the rest of the forest the queue is holding on tx: the members
// that arrived with it and have not been started, in the order the manager put
// them in. The second result reports whether tx is still tracked.
//
// This reads the forest the queue was actually handed, which is the only way to
// say how many members came together and in which order. Watching the ready list
// cannot distinguish one forest of three from three forests released one after
// another, because both let exactly one transaction run at a time.
func parkedForest(t *testing.T, q *DepGraphQueue, tx *types.Transaction) ([]common.Hash, bool) {
	t.Helper()
	q.mu.RLock()
	defer q.mu.RUnlock()

	tracked, ok := q.tracked[tx.Hash()]
	if !ok {
		return nil, false
	}
	parked := make([]common.Hash, 0, len(tracked.next))
	for _, node := range tracked.next {
		hash, ok := hashFromTxRefID(node.VerifierTx.GetRef().GetTxId())
		require.True(t, ok, "a parked member must carry a ref this queue issued")
		parked = append(parked, hash)
	}
	return parked, true
}

// The whole of the forest path, end to end through the real manager: clashing
// transactions that share a batch become one forest, the queue runs them one at
// a time, and a transaction that arrives later and clashes with the forest waits
// for every member of it.
//
// That last part is the manager's rule rather than the queue's, and it is what
// makes the forest more than a convenience. afterFirst clashes with the member
// that runs and settles first, and still must not start until the last member
// has settled too: once a forest is emitted its membership is frozen, and a
// transaction depending on any member depends on all of them.
func TestDepGraphQueue_OneBatchOfClashesBecomesOneForest(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	oneForest(t, q, e, a, b, c)

	// A second batch, one transaction per member of the forest, each clashing
	// with that member alone. All three must wait for the whole forest.
	afterFirst, afterSecond, afterThird := txWithNonce(4), txWithNonce(5), txWithNonce(6)
	later := []*types.Transaction{afterFirst, afterSecond, afterThird}
	for i, tx := range later {
		e.touches(tx, clashKey(i))
	}

	// What each member must still be holding when it is the one running. The
	// first entry is the assertion that the manager handed the queue one forest
	// of three rather than three forests of one, and that it sorted them into
	// the order they were batched in; the rest are the same claim as the forest
	// is consumed.
	rest := [][]common.Hash{
		{b.Hash(), c.Hash()},
		{c.Hash()},
		{},
	}

	// The forest runs in the order its members were batched in, and nothing else
	// runs alongside them -- not even the clash with a member that is already
	// finished.
	for i, want := range []*types.Transaction{a, b, c} {
		requireReady(t, q, 1)
		require.Equal(t, want.Hash(), dequeueHash(t, q), "member %d must run in topological order", i)

		parked, tracked := parkedForest(t, q, want)
		require.True(t, tracked)
		require.Equal(t, rest[i], parked, "member %d must hold the members after it", i)

		if i == 0 {
			// Enqueued now rather than up front, so they reach a manager that
			// already holds the forest in flight and can only block on it.
			for _, tx := range later {
				require.NoError(t, q.Enqueue(tx))
			}
		}
		require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
			"nothing may run while member %d holds the forest", i)

		require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(want)))
	}

	// Every member has now been handed back, so the forest is complete and the
	// three transactions waiting on it are released together.
	requireReady(t, q, len(later))
	started := make(map[common.Hash]bool, len(later))
	for range later {
		started[dequeueHash(t, q)] = true
	}
	require.Equal(t, map[common.Hash]bool{
		afterFirst.Hash(): true, afterSecond.Hash(): true, afterThird.Hash(): true,
	}, started)
}

// A submission that failed never reaches a block, so Complete is what hands that
// member back, and the forest must move on from it the same way it does from a
// member that committed.
func TestDepGraphQueue_ForestMovesOnFromAFailedSubmission(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	oneForest(t, q, e, a, b, c)

	require.Equal(t, a.Hash(), dequeueHash(t, q))
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	q.Complete(a.Hash()) // submission failed
	requireReady(t, q, 1)
	require.Equal(t, b.Hash(), dequeueHash(t, q))

	require.NoError(t, q.Handle(context.Background(), blockWith(1, b)))
	requireReady(t, q, 1)
	require.Equal(t, c.Hash(), dequeueHash(t, q))

	require.NoError(t, q.Handle(context.Background(), blockWith(1, c)))
	require.Zero(t, q.InFlight())
}

// Transactions in one batch that do not all clash become separate forests, and
// the first member of each starts at once: only members of the same forest are
// serialised against each other.
func TestDepGraphQueue_SeparateForestsStartTogether(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	alone, pair1, pair2 := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	e.touches(alone, "own")
	e.touches(pair1, "shared")
	e.touches(pair2, "shared")

	for _, tx := range []*types.Transaction{alone, pair1, pair2} {
		require.NoError(t, q.Enqueue(tx))
	}

	// Two forests: alone by itself, and pair1 with pair2. So two transactions
	// start, and the second member of the pair waits.
	requireReady(t, q, 2)
	require.Never(t, func() bool { return readyCount(q) > 2 }, 200*time.Millisecond, 10*time.Millisecond)
	started := map[common.Hash]bool{dequeueHash(t, q): true, dequeueHash(t, q): true}
	require.Equal(t, map[common.Hash]bool{alone.Hash(): true, pair1.Hash(): true}, started)
}

// A fork: b and c each clash with a but not with each other, so the manager
// emits one set with levels {a} then {b, c}. The queue flattens it and runs the
// three one at a time, in level order.
func TestDepGraphQueue_ForkedSetRunsFlattenedInLevelOrder(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	e.touches(a, "left", "right")
	e.touches(b, "left")
	e.touches(c, "right")
	for _, tx := range []*types.Transaction{a, b, c} {
		require.NoError(t, q.Enqueue(tx))
	}

	rest := [][]common.Hash{{b.Hash(), c.Hash()}, {c.Hash()}, {}}
	for i, want := range []*types.Transaction{a, b, c} {
		requireReady(t, q, 1)
		require.Equal(t, want.Hash(), dequeueHash(t, q), "member %d must run in level order", i)

		parked, tracked := parkedForest(t, q, want)
		require.True(t, tracked)
		require.Equal(t, rest[i], parked, "member %d must hold the members after it", i)
		require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

		require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(want)))
	}
	require.Zero(t, q.InFlight())
}

func TestFlattenLevels(t *testing.T) {
	n := func(id string) *dependencygraph.TransactionNode {
		return &dependencygraph.TransactionNode{VerifierTx: &servicepb.TxWithRef{Ref: &committerpb.TxRef{TxId: id}}}
	}
	a, b, c, d, x := n("a"), n("b"), n("c"), n("d"), n("x")

	got := flattenLevels([]dependencygraph.ExecutionLevels{
		{{a}, {b, c}, {d}},
		{{x}},
	})
	require.Equal(t, []dependencygraph.TxNodeBatch{{a, b, c, d}, {x}}, got)
	require.Empty(t, flattenLevels(nil))
}

// A member that is no longer tracked when its turn comes is handed back rather
// than run, so whatever waits on it is freed, and the forest moves on.
func TestDepGraphQueue_ForestHandsBackMemberNoLongerTracked(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	oneForest(t, q, e, a, b, c)

	require.Equal(t, a.Hash(), dequeueHash(t, q))

	// b lands in a block before its turn, so the queue forgets it while it is
	// still parked on a.
	require.NoError(t, q.Handle(context.Background(), blockWith(1, b)))
	require.Nil(t, q.IsPending(b.Hash()))

	// a is handed back, b cannot be run and is handed back in its place, and the
	// forest carries on with c.
	q.Complete(a.Hash())
	requireReady(t, q, 1)
	require.Never(t, func() bool { return readyCount(q) > 1 }, 200*time.Millisecond, 10*time.Millisecond)
	require.Equal(t, c.Hash(), dequeueHash(t, q))

	require.NoError(t, q.Handle(context.Background(), blockWith(1, c)))
	require.Zero(t, q.InFlight(), "handing the forgotten member back is what completes the forest")
}

// A block that carries a running member and the next one hands the next one back
// instead of running a transaction that already committed.
func TestDepGraphQueue_ForestSkipsMemberCommittedInSameBlock(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	oneForest(t, q, e, a, b, c)

	require.Equal(t, a.Hash(), dequeueHash(t, q))

	require.NoError(t, q.Handle(context.Background(), blockWith(1, a, b)))
	requireReady(t, q, 1)
	require.Never(t, func() bool { return readyCount(q) > 1 }, 200*time.Millisecond, 10*time.Millisecond)
	require.Equal(t, c.Hash(), dequeueHash(t, q))
}

// The id the manager echoes back has to convert to the hash we tracked, or a
// released transaction is never found again.
func TestDepGraphQueue_TxRefIDRoundTrips(t *testing.T) {
	hash := txWithNonce(7).Hash()
	got, ok := hashFromTxRefID(txRefID(hash))
	require.True(t, ok)
	require.Equal(t, hash, got)

	// common.HexToHash would return a hash for each of these rather than fail.
	for _, bad := range []string{"", "0x", hash.Hex()[:40], "tx-id-1", hash.Hex() + "00"} {
		_, ok := hashFromTxRefID(bad)
		require.False(t, ok, "must reject %q", bad)
	}
}

// Every config field has a way of taking the queue down when it is not positive,
// so the constructor substitutes the default instead of passing the value on.
func TestDepGraphQueue_NonPositiveConfigFallsBackToDefaults(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  *config.DepGraphQueue
	}{
		// A zero ChanSize leaves admitted unbuffered and a zero BatchTimeout
		// panics in time.NewTicker; the negative cases reach make() and NewTicker
		// with a negative argument, which panics outright.
		{"zero workers", &config.DepGraphQueue{EndorseWorkers: 0}},
		{"zero chan size", &config.DepGraphQueue{ChanSize: 0}},
		{"zero waiting limit", &config.DepGraphQueue{WaitingTxsLimit: 0}},
		{"zero batch threshold", &config.DepGraphQueue{BatchThreshold: 0}},
		{"zero batch timeout", &config.DepGraphQueue{BatchTimeout: 0}},
		{"negative workers", &config.DepGraphQueue{EndorseWorkers: -1}},
		{"negative chan size", &config.DepGraphQueue{ChanSize: -1}},
		{"negative waiting limit", &config.DepGraphQueue{WaitingTxsLimit: -1}},
		{"negative batch threshold", &config.DepGraphQueue{BatchThreshold: -1}},
		{"negative batch timeout", &config.DepGraphQueue{BatchTimeout: -time.Millisecond}},
		{"zero mvcc retries", &config.DepGraphQueue{MaxMVCCRetries: 0}},
		{"negative mvcc retries", &config.DepGraphQueue{MaxMVCCRetries: -1}},
		{"all at once", &config.DepGraphQueue{
			EndorseWorkers: -1, ChanSize: 0, WaitingTxsLimit: 0,
			BatchThreshold: -1, BatchTimeout: -time.Millisecond, MaxMVCCRetries: -1,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := NewDepGraphQueue(tc.cfg)
			t.Cleanup(q.Close)

			require.Equal(t, defaultEndorseWorkers, q.endorseWorkers)
			require.Equal(t, defaultBatchThreshold, q.batchThreshold)
			require.Equal(t, defaultBatchTimeout, q.batchTimeout)
			require.Equal(t, defaultChanSize, cap(q.admitted))
			require.Equal(t, defaultMaxMVCCRetries, q.maxMVCCRetries)

			// A defaulted WaitingTxsLimit is the one that cannot be read back off
			// the struct, so drive a transaction through to prove Acquire is not
			// parked on an empty slot pool.
			e := newKeyedEndorser(t)
			q.Bind(e)
			tx := txWithNonce(1)
			q.Enqueue(tx)
			requireReady(t, q, 1)
			got, ok := q.Dequeue()
			require.True(t, ok)
			require.Equal(t, tx.Hash(), got.Hash())
		})
	}
}

// Explicit positive values are honoured; only the broken ones are replaced.
func TestDepGraphQueue_PositiveConfigIsHonoured(t *testing.T) {
	q := NewDepGraphQueue(&config.DepGraphQueue{
		EndorseWorkers: 2, ChanSize: 16,
		WaitingTxsLimit: 32, BatchThreshold: 4, BatchTimeout: 5 * time.Millisecond,
		MaxMVCCRetries: 7,
	})
	t.Cleanup(q.Close)

	require.Equal(t, 2, q.endorseWorkers)
	require.Equal(t, 4, q.batchThreshold)
	require.Equal(t, 5*time.Millisecond, q.batchTimeout)
	require.Equal(t, 16, cap(q.admitted))
	require.Equal(t, 7, q.maxMVCCRetries)
}

// fabricCommittedBlock builds a block whose transactions all committed on Fabric.
func fabricCommittedBlock(txs ...*types.Transaction) *domain.Block {
	b := blockWith(1, txs...)
	for i := range b.Transactions {
		b.Transactions[i].FabricTxStatus = blocks.StatusCommitted
	}
	return b
}

// A transaction nothing overwrote keeps the endorsement it was scheduled with,
// so processTx need not execute it again. It is handed over once.
func TestDepGraphQueue_ReusesCurrentEndorsement(t *testing.T) {
	q, e := newDepQueue(t)
	tx := txWithNonce(1)

	q.Enqueue(tx)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	_, ok = q.ReusableEndorsement(tx.Hash())
	require.True(t, ok)
	_, ok = q.ReusableEndorsement(tx.Hash())
	require.False(t, ok, "an endorsement is handed over once")
	require.Equal(t, 1, e.calls())
}

// A transaction that executed before a clashing one committed read the old
// value, so its endorsement is stale and it must execute again.
func TestDepGraphQueue_StaleEndorsementIsNotReused(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	q.Enqueue(second)
	require.Eventually(t, func() bool {
		q.mu.RLock()
		defer q.mu.RUnlock()
		tracked, ok := q.tracked[second.Hash()]
		return ok && tracked.endorsed
	}, 2*time.Second, 5*time.Millisecond, "second's endorsement must be kept before first commits")

	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(first)))
	requireReady(t, q, 1)
	_, ok = q.Dequeue()
	require.True(t, ok)

	_, ok = q.ReusableEndorsement(second.Hash())
	require.False(t, ok, "second read balance before first's write committed")
}

// An endorsement older than the reuse window is not handed back, even when
// nothing it read was written.
func TestDepGraphQueue_OldEndorsementIsNotReused(t *testing.T) {
	q, _ := newDepQueue(t)
	tx := txWithNonce(1)

	q.Enqueue(tx)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	for i := range uint64(reuseWindow) {
		require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(txWithNonce(100+i))))
	}
	_, ok = q.ReusableEndorsement(tx.Hash())
	require.False(t, ok)
}

// A write by a transaction Fabric rejected never happened, so it does not
// stale the endorsement of one that read the key.
func TestDepGraphQueue_InvalidWriteDoesNotStale(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	q.Enqueue(second)
	require.Eventually(t, func() bool {
		q.mu.RLock()
		defer q.mu.RUnlock()
		tracked, ok := q.tracked[second.Hash()]
		return ok && tracked.endorsed
	}, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, q.Handle(context.Background(), blockWith(1, first))) // FabricTxStatus left invalid
	requireReady(t, q, 1)
	_, ok = q.Dequeue()
	require.True(t, ok)

	_, ok = q.ReusableEndorsement(second.Hash())
	require.True(t, ok)
}

// processTx submits the queue's endorsement when it is current, and executes
// again only when the queue has none to give.
func TestProcessTx_ReusesQueueEndorsement(t *testing.T) {
	q, e := newDepQueue(t)
	reused, fresh := txWithNonce(1), txWithNonce(2)
	pResp := &peer.ProposalResponse{Response: &peer.Response{Status: fxcommon.StatusOK}}
	stub := &stubEndorser{execResp: pResp}
	g := &Gateway{TxQueue: q, endorsers: signingClient(stub), endorsementChan: make(chan EndorsedTx, 2)}

	q.Enqueue(reused)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	require.NoError(t, g.processTx(context.Background(), reused))
	require.Equal(t, reused.Hash(), (<-g.endorsementChan).Hash)
	require.Equal(t, 1, e.calls(), "the queue's endorsement is reused")
	require.True(t, stub.lastTS.IsZero(), "processTx must not execute again")

	require.NoError(t, g.processTx(context.Background(), fresh))
	require.Equal(t, fresh.Hash(), (<-g.endorsementChan).Hash)
	require.False(t, stub.lastTS.IsZero(), "an untracked tx is executed")
}

// mvccConflictBlockWithRaw is mvccConflictBlock with RawTx populated, as a real
// block always has it. The bytes are what let a conflict report name the nonce
// of a transaction the queue has no entry for.
func mvccConflictBlockWithRaw(t *testing.T, txs ...*types.Transaction) *domain.Block {
	t.Helper()
	b := mvccConflictBlock(txs...)
	for i, tx := range txs {
		raw, err := tx.MarshalBinary()
		require.NoError(t, err)
		b.Transactions[i].RawTx = raw
	}
	return b
}

// mvccConflictBlock builds a committed block whose transactions the committer
// rejected with an MVCC conflict.
func mvccConflictBlock(txs ...*types.Transaction) *domain.Block {
	b := blockWith(0, txs...)
	for i := range b.Transactions {
		b.Transactions[i].FabricTxStatus = blocks.StatusMVCCConflict
	}
	return b
}

// mvccConflictBlockForAttempt is mvccConflictBlock stamped with the Fabric tx id
// of the attempt that produced the conflict, which is what a committed block
// carries: the committer reports on the envelope it ordered, not on the Ethereum
// transaction in the abstract.
func mvccConflictBlockForAttempt(id string, txs ...*types.Transaction) *domain.Block {
	b := mvccConflictBlock(txs...)
	for i := range b.Transactions {
		b.Transactions[i].FabricTxID = id
	}
	return b
}

// fabricStatusBlock builds a committed block with an arbitrary Fabric status, for
// the failure modes that must not be retried.
func fabricStatusBlock(status blocks.Status, txs ...*types.Transaction) *domain.Block {
	b := blockWith(0, txs...)
	for i := range b.Transactions {
		b.Transactions[i].FabricTxStatus = status
	}
	return b
}

// An MVCC conflict is not the transaction's fault, so it is executed again and
// offered back to a worker rather than reported as failed.
func TestDepGraphQueue_MVCCConflictIsRetried(t *testing.T) {
	q, e := newDepQueue(t)
	tx := txWithNonce(1)
	e.touches(tx, "balance")

	q.Enqueue(tx)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(tx)))

	// Offered to a worker again rather than reported as failed.
	requireReady(t, q, 1)
	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, tx.Hash(), got.Hash())

	// Still tracked across the retry, so IsPending keeps answering for it and the
	// client never sees the transaction disappear.
	require.NotNil(t, q.IsPending(tx.Hash()))

	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(tx)))
	require.Nil(t, q.IsPending(tx.Hash()))
}

// The endorsement that conflicted must not be handed to the retry: it read state
// that has since been written, which is what the conflict means. With nothing to
// reuse, processTx falls through to executing the transaction again.
func TestDepGraphQueue_ConflictDiscardsStaleEndorsement(t *testing.T) {
	q, e := newDepQueue(t)
	tx := txWithNonce(1)
	e.touches(tx, "balance")

	q.Enqueue(tx)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	// The first attempt had one to reuse.
	_, reusable := q.ReusableEndorsement(tx.Hash())
	require.True(t, reusable)

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(tx)))
	requireReady(t, q, 1)
	_, ok = q.Dequeue()
	require.True(t, ok)

	_, reusable = q.ReusableEndorsement(tx.Hash())
	require.False(t, reusable, "the retry must execute again rather than reuse the endorsement that conflicted")
}

// A retry does not go back through the dependency manager. Re-entering it would
// build a second node whose keys collide with the first — which the manager
// still holds, since the queue keeps that node to protect the dependents — so
// the retry would wait on a node that is deliberately never fed back.
func TestDepGraphQueue_RetryDoesNotReEnterTheManager(t *testing.T) {
	q, e := newDepQueue(t)
	tx := txWithNonce(1)
	e.touches(tx, "balance")

	q.Enqueue(tx)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)
	endorsements := e.calls()

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(tx)))
	requireReady(t, q, 1)

	require.Equal(t, endorsements, e.calls(),
		"a tracked retry must not be endorsed by the queue again; the worker re-executes it")
}

// The point of the whole design: a transaction being retried has not written
// yet, so its dependents must keep waiting. Releasing its node would tell the
// manager otherwise, and the dependent would endorse against state missing this
// transaction's write and conflict in turn.
func TestDepGraphQueue_RetryKeepsHoldingDependents(t *testing.T) {
	q, e := newDepQueue(t)
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	q.Enqueue(second)
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(first)))

	// The retry is served; the dependent is not. Exactly one transaction is
	// ready, and it is the one being retried.
	requireReady(t, q, 1)
	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, first.Hash(), got.Hash(), "the retry is served, not the dependent")
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"the dependent must stay held while the transaction ahead of it is retried")

	// Only once the retry reaches a final outcome does the dependent go.
	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(first)))
	requireReady(t, q, 1)
	got, ok = q.Dequeue()
	require.True(t, ok)
	require.Equal(t, second.Hash(), got.Hash())

	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(second)))
	require.Zero(t, q.InFlight())
}

// Exhausting the budget should be unreachable: a retry re-executes while the
// graph still holds every key it touches, so under the single-gateway assumption
// nothing else can be writing them and the second attempt should commit. Getting
// here means conflicts come from outside the graph, and releasing the node then
// admits the dependents into a system that just failed this transaction
// repeatedly. A debug build says so; a release build takes the lesser evil and
// releases them rather than stranding them for good.
func TestDepGraphQueue_ExhaustedRetryIsFatalInDebug(t *testing.T) {
	e := newKeyedEndorser(t)
	q := NewDepGraphQueue(&config.DepGraphQueue{MaxMVCCRetries: 1})
	q.Bind(e)
	t.Cleanup(q.Close)

	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	q.Enqueue(first)
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)
	q.Enqueue(second)

	// One retry, which is allowed and must not panic.
	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(first)))
	requireReady(t, q, 1)
	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, first.Hash(), got.Hash())

	// The next conflict is past the budget.
	exhaust := func() { _ = q.Handle(context.Background(), mvccConflictBlock(first)) }
	if fxcommon.DebugBuild {
		require.Panics(t, exhaust, "a debug build must not quietly release the dependents of a tx it gave up on")
		return
	}
	exhaust()
	require.Never(t, func() bool { return q.IsPending(first.Hash()) != nil }, 100*time.Millisecond, 10*time.Millisecond,
		"a transaction past its budget is untracked, not retried again")

	// Release build: the dependent is let go rather than stranded, and is
	// expected to conflict in turn — which is exactly why debug builds panic.
	requireReady(t, q, 1)
	got, ok = q.Dequeue()
	require.True(t, ok)
	require.Equal(t, second.Hash(), got.Hash())
	require.Nil(t, q.IsPending(first.Hash()))
}

// Only an MVCC conflict is retried. The other failures are deterministic, so
// another attempt would fail the same way and only delay the client's answer.
func TestDepGraphQueue_DeterministicFailuresAreNotRetried(t *testing.T) {
	for _, status := range []blocks.Status{
		blocks.StatusInvalidSignature,
		blocks.StatusMalformed,
		blocks.StatusDuplicateTxID,
	} {
		t.Run(status.String(), func(t *testing.T) {
			q, _ := newDepQueue(t)
			tx := txWithNonce(1)

			q.Enqueue(tx)
			requireReady(t, q, 1)
			_, ok := q.Dequeue()
			require.True(t, ok)

			require.NoError(t, q.Handle(context.Background(), fabricStatusBlock(status, tx)))
			require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)
			require.Nil(t, q.IsPending(tx.Hash()))
		})
	}
}

// An MVCC conflict arriving for a transaction the queue has no entry for is
// final: the entry is what would carry a retry across attempts, so without one
// there is nothing to retry from. It is reported and dropped, not rescheduled.
//
// The queue used to manufacture an entry and submit the transaction again, which
// covered one of six crash-loss windows while the others stayed silent, submitted
// on behalf of a caller that no longer existed, and on an empty-store replay
// could commit a transaction its sender had long abandoned.
func TestDepGraphQueue_UntrackedConflictIsFinal(t *testing.T) {
	q, e := newDepQueue(t)
	tx := txWithNonce(1)
	e.touches(tx, "balance")

	// No Enqueue: as far as this queue is concerned the transaction is unknown.
	require.NoError(t, q.Handle(context.Background(), mvccConflictBlockWithRaw(t, tx)))

	require.Never(t, func() bool { return readyCount(q) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"an untracked conflict must not be scheduled")
	require.Nil(t, q.IsPending(tx.Hash()), "and must not be tracked, so the hash answers null")
	require.Zero(t, q.InFlight())
	require.Zero(t, e.calls(), "nothing is executed for it")
}

// Once the queue is live the same event is a loss worth reporting -- a
// transaction this gateway accepted is final and has no receipt -- but it is not
// a broken invariant, so it is logged and dropped rather than panicked on.
//
// What makes that the difference between a log line and an outage: a transaction
// in flight when the process restarts is submitted by one process and answered to
// the next, which has no entry for it, and an ambiguous submit failure has
// Complete drop the entry while the envelope may already be at the orderer.
// Neither is a bug, so neither belongs behind DebugPanic, which is reserved for
// a state that cannot arise -- this one arises on an ordinary restart.
func TestDepGraphQueue_UntrackedConflictWhenLiveIsLoggedNotFatal(t *testing.T) {
	logs := observeCoreLogs(t)
	q, e := newDepQueue(t)
	q.GoLive()
	tx := txWithNonce(1)
	e.touches(tx, "balance")

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlockWithRaw(t, tx)),
		"a restart with work in flight must not bring the gateway down")

	// Reported, and at a level that does not read as a gateway bug: only one of
	// the causes is, and nothing here can tell which.
	line := logs.find(t, "[MVCC-UNTRACKED]")
	require.Equal(t, zapcore.WarnLevel, line.level)
	require.Contains(t, line.msg, tx.Hash().Hex())

	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"and nothing is scheduled for it")
	require.Nil(t, q.IsPending(tx.Hash()))
	require.Zero(t, e.calls(), "nothing is executed for it")
}

// The replay hazard, which is why the adoption path is gone. A gateway started
// against an existing chain with an empty block store resumes at block 0 and
// replays the whole ledger, so every historical conflict arrives untracked. Each
// one must be reported and dropped: re-executing them submitted transactions
// nobody asked for, and one whose sender never reused that nonce could still
// commit.
func TestDepGraphQueue_ReplayedConflictsScheduleNothing(t *testing.T) {
	q, e := newDepQueue(t)

	historical := []*types.Transaction{txWithNonce(1), txWithNonce(2), txWithNonce(3)}
	for _, tx := range historical {
		e.touches(tx, "balance")
		require.NoError(t, q.Handle(context.Background(), mvccConflictBlockWithRaw(t, tx)))
	}

	require.Never(t, func() bool { return readyCount(q) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"replaying history must not schedule anything")
	require.Zero(t, q.InFlight())
	require.Zero(t, e.calls(), "and must not re-execute a single historical transaction")
	for _, tx := range historical {
		require.Nil(t, q.IsPending(tx.Hash()))
	}
}

// A conflict whose raw bytes will not decode is no different: it is final too,
// and reported with an unknown nonce rather than treated as a fault. It used to
// debug-panic, because without the bytes there was nothing to re-execute — a
// problem that only existed while the queue tried to re-execute it at all.
func TestDepGraphQueue_UndecodableUntrackedConflictIsFinal(t *testing.T) {
	q, e := newDepQueue(t)
	b := mvccConflictBlock(txWithNonce(99)) // blockWith leaves RawTx empty

	require.NoError(t, q.Handle(context.Background(), b), "a conflict it cannot decode is not a fault")
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)
	require.Zero(t, q.InFlight())
	require.Zero(t, e.calls())
}

// A committed transaction with nothing tracking it is just old news: it was
// already completed, or it predates a restart. Nothing to do.
func TestDepGraphQueue_UntrackedCommitIsIgnored(t *testing.T) {
	q, _ := newDepQueue(t)
	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(txWithNonce(99))))
	require.Zero(t, q.InFlight())
}

// Complete accepts an untracked hash and must do nothing with it: it means a
// submission failed for a transaction that was already finished. It creates no
// tracking, schedules no work, and executes nothing.
func TestDepGraphQueue_CompleteNeverSchedules(t *testing.T) {
	e := newKeyedEndorser(t)
	q := NewDepGraphQueue(nil)
	q.Bind(e)
	t.Cleanup(q.Close)

	tx := txWithNonce(1)
	q.Complete(tx.Hash())

	require.Zero(t, q.InFlight(), "Complete must not create tracking for an unknown hash")
	require.Nil(t, q.IsPending(tx.Hash()))
	require.Never(t, func() bool { return readyCount(q) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"Complete must never schedule work")
	require.Zero(t, e.calls(), "Complete must not cause an endorsement")
}

// An untracked conflict holds no graph node, so it cannot strand anything behind
// it: a live transaction on the same key keeps running to its own conclusion,
// unaffected by the conflict report.
func TestDepGraphQueue_UntrackedConflictStrandsNothing(t *testing.T) {
	q, e := newDepQueue(t)
	live, lost := txWithNonce(1), txWithNonce(2)
	e.touches(live, "balance")
	e.touches(lost, "balance")

	// live is in flight and holding "balance".
	require.NoError(t, q.Enqueue(live))
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	// lost arrives as an untracked conflict on the same key, and is dropped.
	require.NoError(t, q.Handle(context.Background(), mvccConflictBlockWithRaw(t, lost)))
	require.Nil(t, q.IsPending(lost.Hash()))

	// live is untouched by it and completes normally, releasing its own node.
	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(live)))
	require.Zero(t, q.InFlight())
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"nothing was queued behind the dropped conflict")
}

// oneBlock concatenates the given blocks' transactions into a single block, which
// is how a block carrying more than one attempt of one transaction is built.
func oneBlock(bs ...*domain.Block) *domain.Block {
	out := &domain.Block{BlockNumber: 7}
	for _, b := range bs {
		out.Transactions = append(out.Transactions, b.Transactions...)
	}
	return out
}

// retriesOf is the budget charged against a tracked transaction, or -1 if it is
// not tracked.
func retriesOf(q *DepGraphQueue, hash common.Hash) int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if t, ok := q.tracked[hash]; ok {
		return t.retries
	}
	return -1
}

// A block can carry two Fabric attempts of one Ethereum transaction — an
// ambiguous submit failure untracks one while the client resubmits it, or a
// second writer sends one — and the committed attempt is the transaction's
// answer. The conflicted sibling must not be scheduled: its transaction is
// already decided, and the nonce the retry would spend is spent.
//
// Both orders are tested because the fix is in Handle rather than in
// untrackOrRetry, whose arms cannot tell which of two outcomes is authoritative.
// Untreated, conflict-first leaves the transaction on the ready list with no
// entry behind it, and committed-first reports it as an entry the bookkeeping
// lost and debug-panics.
func TestDepGraphQueue_DuplicateAttemptsResolveOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		block func(tx *types.Transaction) *domain.Block
	}{
		{"conflict first", func(tx *types.Transaction) *domain.Block {
			return oneBlock(mvccConflictBlockWithRaw(t, tx), fabricCommittedBlock(tx))
		}},
		{"committed first", func(tx *types.Transaction) *domain.Block {
			return oneBlock(fabricCommittedBlock(tx), mvccConflictBlockWithRaw(t, tx))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, e := newDepQueue(t)
			q.GoLive() // past catch-up, where a lost entry is reported rather than ignored
			tx := txWithNonce(1)
			e.touches(tx, "balance")

			require.NoError(t, q.Enqueue(tx))
			requireReady(t, q, 1)
			_, ok := q.Dequeue()
			require.True(t, ok)
			endorsements := e.calls()

			require.NoError(t, q.Handle(context.Background(), tc.block(tx)))

			require.Never(t, func() bool { return readyCount(q) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
				"the committed attempt decides the transaction, so nothing may be offered to a worker again")
			require.Nil(t, q.IsPending(tx.Hash()), "and it is untracked, exactly once")
			require.Zero(t, q.InFlight())
			require.Equal(t, endorsements, e.calls(), "nothing is executed for the collapsed attempt")
		})
	}
}

// The node of a transaction resolved twice in one block goes back to the manager
// once, so whatever queued behind its keys is released once and is not left
// waiting.
func TestDepGraphQueue_DuplicateAttemptsReleaseDependentsOnce(t *testing.T) {
	q, e := newDepQueue(t)
	q.GoLive()
	first, second := txWithNonce(1), txWithNonce(2)
	e.touches(first, "balance")
	e.touches(second, "balance")

	require.NoError(t, q.Enqueue(first))
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)
	require.NoError(t, q.Enqueue(second))
	requireReady(t, q, 0) // held behind first's key

	block := oneBlock(mvccConflictBlockWithRaw(t, first), fabricCommittedBlock(first))
	require.NoError(t, q.Handle(context.Background(), block))

	requireReady(t, q, 1)
	got, ok := q.Dequeue()
	require.True(t, ok)
	require.Equal(t, second.Hash(), got.Hash(), "the dependent goes, and it is the only thing that does")
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond)
}

// Two conflicted attempts of one transaction in one block are one conflict: the
// transaction is re-executed once and charged once. Charging twice would spend a
// budget of one entirely on this block and reach giveUp, which drops the
// transaction and debug-panics; appending twice would put two live attempts of it
// on the ready list, the state attribution exists to prevent.
func TestDepGraphQueue_RepeatedConflictsAreOneConflict(t *testing.T) {
	e := newKeyedEndorser(t)
	q := NewDepGraphQueue(&config.DepGraphQueue{MaxMVCCRetries: 1})
	q.Bind(e)
	t.Cleanup(q.Close)
	q.GoLive()

	tx := txWithNonce(1)
	e.touches(tx, "balance")

	require.NoError(t, q.Enqueue(tx))
	requireReady(t, q, 1)
	_, ok := q.Dequeue()
	require.True(t, ok)

	block := oneBlock(mvccConflictBlockWithRaw(t, tx), mvccConflictBlockWithRaw(t, tx))
	require.NoError(t, q.Handle(context.Background(), block))

	requireReady(t, q, 1)
	require.Never(t, func() bool { return readyCount(q) > 1 }, 300*time.Millisecond, 10*time.Millisecond,
		"one transaction appears on the ready list once, however many attempts of it the block carried")
	require.NotNil(t, q.IsPending(tx.Hash()), "it is still the queue's, awaiting the retry")
	require.Equal(t, 1, retriesOf(q, tx.Hash()), "one conflict, one attempt spent")
}

// A conflict for a transaction this queue has not started belongs to an earlier
// attempt, and this entry's own attempt is still to come, so nothing further is
// scheduled. Reached the way a resubmission reaches it: the client resubmits a
// transaction whose earlier attempt is still unresolved, so the entry is fresh
// and has no node while the conflict belongs to that earlier attempt. The fresh
// attempt must be left to land, and must not be submitted a second time.
func TestDepGraphQueue_ConflictForResubmittedUnstartedTxSchedulesNothing(t *testing.T) {
	q, e := newDepQueue(t)
	blocker, resubmitted := txWithNonce(1), txWithNonce(2)
	e.touches(blocker, "balance")
	e.touches(resubmitted, "balance")

	// blocker holds the key, so the resubmitted tx is tracked but never started.
	require.NoError(t, q.Enqueue(blocker))
	requireReady(t, q, 1)
	require.Equal(t, blocker.Hash(), dequeueHash(t, q))
	require.NoError(t, q.Enqueue(resubmitted))
	require.NotNil(t, q.IsPending(resubmitted.Hash()))
	require.Never(t, func() bool { return readyCount(q) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"the resubmitted tx waits on the key blocker holds")

	// The earlier attempt's conflict arrives now.
	require.NoError(t, q.Handle(context.Background(), mvccConflictBlockWithRaw(t, resubmitted)),
		"a conflict for a transaction still awaiting release must not be fatal")
	require.NotNil(t, q.IsPending(resubmitted.Hash()), "the fresh attempt keeps its entry")
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"the conflict must not schedule it ahead of the key it is waiting on")

	// Once the key frees up it runs, exactly once.
	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(blocker)))
	requireReady(t, q, 1)
	require.Equal(t, resubmitted.Hash(), dequeueHash(t, q))
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"it must not be offered a second time")
}

// A conflict for a resubmitted transaction that has been started but not yet
// dequeued belongs to the attempt that preceded it: nothing has taken the fresh
// one, so no committed block can be reporting on it. It must not be scheduled a
// second time.
func TestDepGraphQueue_ConflictForStartedResubmissionSchedulesNothing(t *testing.T) {
	q, _ := newDepQueue(t)
	a := txWithNonce(1)

	// First attempt: started, dequeued for submission, then the submit fails.
	require.NoError(t, q.Enqueue(a))
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))
	q.Complete(a.Hash())

	// The wallet resends the same tx; the fresh attempt is started but not dequeued.
	require.Eventually(t, func() bool { return q.Enqueue(a) == nil }, 2*time.Second, 10*time.Millisecond)
	requireReady(t, q, 1)

	// The first attempt reached the orderer after all and comes back conflicted.
	require.NoError(t, q.Handle(context.Background(), mvccConflictBlockWithRaw(t, a)))
	require.NotNil(t, q.IsPending(a.Hash()), "the fresh attempt keeps its entry")
	require.Never(t, func() bool { return readyCount(q) > 1 }, 200*time.Millisecond, 10*time.Millisecond,
		"a stale conflict must not put a second copy on the ready list")
	require.Equal(t, a.Hash(), dequeueHash(t, q))
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"it must not be offered a second time")
}

// Both attempts have been submitted, so nothing about the entry's position in the
// pipeline tells them apart -- not the node, not whether a worker has taken it.
// Only the attempt id does. The conflict belongs to the attempt Complete
// abandoned, so the live one must not be scheduled a second time.
func TestDepGraphQueue_ConflictFromAnAbandonedAttemptSchedulesNothing(t *testing.T) {
	q, _ := newDepQueue(t)
	a := txWithNonce(1)

	// First attempt: dequeued and submitted, then the submit fails ambiguously and
	// Complete untracks it -- while an orderer is holding the envelope after all.
	require.NoError(t, q.Enqueue(a))
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))
	q.RecordAttempt(a.Hash(), "attempt-1")
	q.Complete(a.Hash())

	// The wallet resends it, and the fresh entry is dequeued and submitted in turn.
	require.Eventually(t, func() bool { return q.Enqueue(a) == nil }, 2*time.Second, 10*time.Millisecond)
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))
	q.RecordAttempt(a.Hash(), "attempt-2")

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlockForAttempt("attempt-1", a)))

	require.NotNil(t, q.IsPending(a.Hash()), "the live attempt keeps its entry")
	require.Never(t, func() bool { return readyCount(q) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"a conflict from an abandoned attempt must not reschedule the live one")
}

// The counterpart, so the gate cannot pass by refusing everything: a conflict
// carrying the id of the attempt this entry really submitted is its own, and is
// retried exactly as before.
func TestDepGraphQueue_ConflictFromTheSubmittedAttemptIsRetried(t *testing.T) {
	q, _ := newDepQueue(t)
	a := txWithNonce(1)

	require.NoError(t, q.Enqueue(a))
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))
	q.RecordAttempt(a.Hash(), "attempt-1")

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlockForAttempt("attempt-1", a)))
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))
}

// retry forgets the identity of the attempt that conflicted, so the same block
// arriving twice cannot earn the transaction a second retry. Orderer.Broadcast can
// resend an envelope after a failed Send, so a redelivery is not hypothetical.
func TestDepGraphQueue_RedeliveredConflictAfterARetrySchedulesNothing(t *testing.T) {
	q, _ := newDepQueue(t)
	a := txWithNonce(1)

	require.NoError(t, q.Enqueue(a))
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))
	q.RecordAttempt(a.Hash(), "attempt-1")

	blk := mvccConflictBlockForAttempt("attempt-1", a)
	require.NoError(t, q.Handle(context.Background(), blk))
	requireReady(t, q, 1) // retried once, and the budget would allow another

	// The very same block again. The attempt it names is finished and forgotten,
	// so there is nothing for it to be attributed to.
	require.NoError(t, q.Handle(context.Background(), blk))
	require.Never(t, func() bool { return readyCount(q) > 1 }, 200*time.Millisecond, 10*time.Millisecond,
		"a redelivered conflict must not schedule a second copy")
}

// A block that names no attempt for a transaction cannot have come from either
// delivery path, so it means something upstream is broken rather than that a
// transaction went badly. A debug build stops on it whatever the transaction's
// outcome was, and whether or not the queue has an attempt to compare against; a
// release build carries on as it did before attribution existed.
//
// Only once the queue is live, which is why GoLive is called here: catch-up
// blocks carry ids this process never minted, so they are not its to vouch for.
func TestDepGraphQueue_BlockWithoutAnAttemptIDIsFatalInDebug(t *testing.T) {
	for _, tc := range []struct {
		name  string
		block func(*types.Transaction) *domain.Block
	}{
		{name: "conflicted", block: func(tx *types.Transaction) *domain.Block { return mvccConflictBlock(tx) }},
		{name: "committed", block: func(tx *types.Transaction) *domain.Block { return fabricCommittedBlock(tx) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := newDepQueue(t)
			q.GoLive()
			a := txWithNonce(1)
			require.NoError(t, q.Enqueue(a))
			requireReady(t, q, 1)
			require.Equal(t, a.Hash(), dequeueHash(t, q))

			blk := tc.block(a)
			blk.Transactions[0].FabricTxID = ""

			handle := func() { _ = q.Handle(context.Background(), blk) }
			if fxcommon.DebugBuild {
				require.Panics(t, handle, "a debug build stops on a block that names no attempt")
				return
			}
			require.NotPanics(t, handle)
		})
	}
}

// The same block before the queue is live is routine: those transactions predate
// this process, so there is no attempt of its own to attribute them to.
func TestDepGraphQueue_BlockWithoutAnAttemptIDIsIgnoredDuringCatchUp(t *testing.T) {
	q, _ := newDepQueue(t)
	a := txWithNonce(1)

	blk := mvccConflictBlock(a)
	blk.Transactions[0].FabricTxID = ""

	require.NotPanics(t, func() { _ = q.Handle(context.Background(), blk) },
		"catching up on a block that names no attempt must not be fatal")
}

// An attempt handed to the submitter always has an id, because the endorsement it
// was built from always carries a proposal. Recording nothing would leave the
// entry looking as though it had submitted nothing, so a debug build stops.
func TestDepGraphQueue_RecordingAnUnnamedAttemptIsFatalInDebug(t *testing.T) {
	q, _ := newDepQueue(t)
	a := txWithNonce(1)
	require.NoError(t, q.Enqueue(a))

	record := func() { q.RecordAttempt(a.Hash(), "") }
	if fxcommon.DebugBuild {
		require.Panics(t, record, "a debug build stops on an attempt with no id")
		return
	}
	require.NotPanics(t, record)
}

// The same invariant asserted at the point of use: a conflict with no attempt id
// cannot be attributed, so staleConflict stops rather than guessing. Handle
// normally stops first, which is why this exercises the predicate directly.
func TestDepGraphQueue_AttributingAnUnnamedConflictIsFatalInDebug(t *testing.T) {
	entry := &trackedTx{tx: txWithNonce(1), attemptID: "attempt-1", dequeued: true}

	attribute := func() { _ = entry.staleConflict("") }
	if fxcommon.DebugBuild {
		require.Panics(t, attribute, "a debug build stops on a conflict that names no attempt")
		return
	}
	require.NotPanics(t, attribute)
	require.False(t, entry.staleConflict(""), "a release build falls back to pre-attribution behaviour")
}

// The tests below cover the seam between the two features: forest scheduling,
// which parks the members that clash with the one running, and the MVCC retry,
// which keeps a conflicted transaction tracked instead of finishing it. Each
// feature has its own tests above; these drive both at once.

// A retried transaction has not written yet, so the members parked on it must
// stay parked: they clash with it, and starting one now would put two clashing
// transactions in flight at once. This is the same reason retry keeps its node.
func TestDepGraphQueue_RetriedForestMemberKeepsTheRestParked(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	oneForest(t, q, e, a, b, c)

	require.Equal(t, a.Hash(), dequeueHash(t, q))

	parked, tracked := parkedForest(t, q, a)
	require.True(t, tracked)
	require.Equal(t, []common.Hash{b.Hash(), c.Hash()}, parked, "b and c start out parked on a")

	// a conflicts, so it is executed again rather than finished.
	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(a)))

	// Offered back exactly once, and by the retry rather than by the forest.
	requireReady(t, q, 1)
	require.Never(t, func() bool { return readyCount(q) > 1 }, 200*time.Millisecond, 10*time.Millisecond,
		"a retry must not also start a member parked behind it")
	require.Equal(t, a.Hash(), dequeueHash(t, q))

	parked, tracked = parkedForest(t, q, a)
	require.True(t, tracked, "a stays tracked across the retry")
	require.Equal(t, []common.Hash{b.Hash(), c.Hash()}, parked,
		"b and c are still parked on a, in order, after the retry")
}

// Once the retried transaction finally commits, the forest picks up where it left
// off: the next member starts, and the one after it is parked on that.
func TestDepGraphQueue_ForestResumesAfterARetry(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	oneForest(t, q, e, a, b, c)

	require.Equal(t, a.Hash(), dequeueHash(t, q))

	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(a)))
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))

	// The second attempt commits, which releases the forest.
	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(a)))
	require.Nil(t, q.IsPending(a.Hash()), "a is finished once it commits")

	requireReady(t, q, 1)
	require.Equal(t, b.Hash(), dequeueHash(t, q), "b runs once a is done")
	parked, tracked := parkedForest(t, q, b)
	require.True(t, tracked)
	require.Equal(t, []common.Hash{c.Hash()}, parked, "c is now parked on b")

	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(b)))
	requireReady(t, q, 1)
	require.Equal(t, c.Hash(), dequeueHash(t, q), "c runs last")
}

// A member can outlast several attempts at the transaction ahead of it. The whole
// retry budget is spent without the forest moving.
func TestDepGraphQueue_ForestHoldsAcrossRepeatedRetries(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(2))
	a, b := txWithNonce(1), txWithNonce(2)
	oneForest(t, q, e, a, b)

	require.Equal(t, a.Hash(), dequeueHash(t, q))

	// Every attempt the budget allows, each time offering only a back.
	for attempt := range defaultMaxMVCCRetries {
		require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(a)))
		requireReady(t, q, 1)
		require.Equal(t, a.Hash(), dequeueHash(t, q), "attempt %d must offer a, not b", attempt+2)

		parked, tracked := parkedForest(t, q, a)
		require.True(t, tracked)
		require.Equal(t, []common.Hash{b.Hash()}, parked, "b stays parked on attempt %d", attempt+2)
	}

	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(a)))
	requireReady(t, q, 1)
	require.Equal(t, b.Hash(), dequeueHash(t, q), "b runs only once a is done")
}

// Giving up is a final outcome, so the forest must move on rather than stay
// parked on a transaction that will never run again. A debug build panics first,
// for the reason giveUp documents: the members released here face whatever
// refused the transaction ahead of them.
func TestDepGraphQueue_GivingUpStartsTheNextForestMember(t *testing.T) {
	cfg := pinnedBatches(2)
	cfg.MaxMVCCRetries = 1
	q, e := newDepQueueWith(t, cfg)

	a, b := txWithNonce(1), txWithNonce(2)
	oneForest(t, q, e, a, b)

	require.Equal(t, a.Hash(), dequeueHash(t, q))

	// The one attempt the budget allows.
	require.NoError(t, q.Handle(context.Background(), mvccConflictBlock(a)))
	requireReady(t, q, 1)
	require.Equal(t, a.Hash(), dequeueHash(t, q))
	parked, _ := parkedForest(t, q, a)
	require.Equal(t, []common.Hash{b.Hash()}, parked, "b is still parked while a has budget left")

	// The next conflict is past the budget, so a is given up on.
	exhaust := func() { _ = q.Handle(context.Background(), mvccConflictBlock(a)) }
	if fxcommon.DebugBuild {
		require.Panics(t, exhaust, "a debug build surfaces a transaction it gave up on")
		return
	}
	exhaust()

	require.Nil(t, q.IsPending(a.Hash()), "a is untracked once it is given up on")
	requireReady(t, q, 1)
	require.Equal(t, b.Hash(), dequeueHash(t, q), "b must not stay parked on a transaction that is gone")
}

// A conflict for a transaction this queue has not started belongs to an earlier
// attempt, and another attempt is already in flight for it, so nothing further is
// scheduled. Here the transaction is a forest member parked behind one it clashes
// with: it must still run exactly once, when its turn comes, and must not be put
// on the ready list by the conflict as well.
func TestDepGraphQueue_ConflictForParkedForestMemberSchedulesNothing(t *testing.T) {
	q, e := newDepQueueWith(t, pinnedBatches(3))
	a, b, c := txWithNonce(1), txWithNonce(2), txWithNonce(3)
	oneForest(t, q, e, a, b, c)

	require.Equal(t, a.Hash(), dequeueHash(t, q))
	parked, _ := parkedForest(t, q, a)
	require.Equal(t, []common.Hash{b.Hash(), c.Hash()}, parked, "b and c are parked on a")

	// One block: a commits, and b comes back conflicted while still parked on a.
	blk := fabricCommittedBlock(a)
	blk.Transactions = append(blk.Transactions, mvccConflictBlock(b).Transactions...)
	require.NoError(t, q.Handle(context.Background(), blk),
		"a conflict for an unstarted transaction is a legitimate state, not a fatal one")

	require.NotNil(t, q.IsPending(b.Hash()), "b keeps its entry; an attempt is still coming")
	requireReady(t, q, 1)
	require.Never(t, func() bool { return readyCount(q) > 1 }, 200*time.Millisecond, 10*time.Millisecond,
		"b must be started once by the forest, not also by the conflict")
	require.Equal(t, b.Hash(), dequeueHash(t, q), "b runs exactly once, when its turn comes")

	// And the forest still finishes in order behind it.
	require.NoError(t, q.Handle(context.Background(), fabricCommittedBlock(b)))
	requireReady(t, q, 1)
	require.Equal(t, c.Hash(), dequeueHash(t, q))
}
