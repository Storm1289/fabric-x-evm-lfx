/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package core

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
	"github.com/Chaguar/committer/utils/monitoring"
	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/hyperledger/fabric-lib-go/common/flogging"
	fc "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-evm/gateway/config"
	"github.com/hyperledger/fabric-x-evm/gateway/domain"
	"github.com/hyperledger/fabric-x-evm/gateway/metrics"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/blocks"
)

var depGraphLogger = flogging.MustGetLogger("gateway.core.depgraph_queue")

const (
	// defaultEndorseWorkers drain the admitted channel. Enqueue runs under the
	// nonce gate's write lock, so the endorsement cannot happen there.
	defaultEndorseWorkers = 8
	// defaultChanSize buffers each hop. The manager sizes an internal channel
	// from cap(IncomingTxs), so an unbuffered one would starve it.
	defaultChanSize = 1024
	// defaultWaitingTxsLimit caps what the graph holds. Only a positive value
	// works: the manager's Acquire waits for one free slot and then subtracts the
	// whole batch, so it parks forever on a limit of zero and nothing can ever
	// release it. A limit below defaultBatchThreshold merely lets a batch overdraw
	// the counter, which serialises batches rather than breaking them.
	defaultWaitingTxsLimit = 1 << 16
	// defaultBatchThreshold and defaultBatchTimeout size the batches handed to
	// the manager: send at the threshold, or on the timeout if traffic is thin.
	// Both are guesses pending guidance from the committer side.
	defaultBatchThreshold = 64
	defaultBatchTimeout   = 10 * time.Millisecond
	// defaultMaxMVCCRetries is how many extra attempts a transaction gets after
	// an MVCC conflict. Small on purpose: the retries must finish before the
	// nonce gate's reaper drops the sender's later nonces, which stay parked
	// behind it the whole time (see config.DepGraphQueue.MaxMVCCRetries).
	defaultMaxMVCCRetries = 3
)

// positiveOrDefault resolves one optional override. A zero value is the
// documented way to ask for the default; a non-positive one is a mistake, and
// the specific ways each field breaks are why none of them is passed through:
// zero EndorseWorkers leaves nothing draining admitted until Enqueue panics on a
// full channel, a zero ChanSize makes that channel unbuffered so the panic comes
// almost immediately, a zero WaitingTxsLimit parks the manager's first Acquire
// forever, a negative BatchThreshold panics in make(), and a non-positive
// BatchTimeout panics in time.NewTicker.
func positiveOrDefault[T int | time.Duration](name string, override T, def T) T {
	if override <= 0 {
		if override < 0 {
			depGraphLogger.Warnf(
				"config.DepGraphQueue.%s must be positive, got %v; falling back to %v", name, override, def)
		}
		return def
	}
	return override
}

// txRefID is the id the manager knows a transaction by. TxRef.TxId is a plain
// string the manager never interprets, so this queue puts the Ethereum hash
// there and gets the same bytes back on release. No Fabric transaction id is
// involved on either side.
func txRefID(hash common.Hash) string { return hash.Hex() }

// hashFromTxRefID reverses txRefID, reporting whether the id was one this queue
// produced. The check is not decoration: common.HexToHash truncates or pads
// anything malformed and returns a hash rather than an error, so without it an
// unexpected id would silently become the zero hash and the transaction would
// look untracked.
func hashFromTxRefID(id string) (common.Hash, bool) {
	if len(id) != 2+2*common.HashLength || id[:2] != "0x" {
		return common.Hash{}, false
	}
	raw, err := hex.DecodeString(id[2:])
	if err != nil {
		return common.Hash{}, false
	}
	return common.BytesToHash(raw), true
}

// txEndorser produces the read-write set the manager schedules on.
//
// ExecuteTransaction returns an endorsement or fails outright, with no partial
// result and one endorser's failure failing the whole call. "Endorsement" is
// wider than "success": a success, an EVM revert and a failed EVM execution all
// come back as endorsements and all reach a block, the last two with a status=0
// receipt.
//
// A failure drops the transaction (see submitToManager), because the error value
// does not say which kind it was -- all are flat fmt.Errorf strings. The
// categories and what each should do instead are in
// docs/TODO_ENDORSEMENT_ERROR_MODEL.md.
type txEndorser interface {
	ExecuteTransaction(ctx context.Context, tx *types.Transaction) (sdk.Endorsement, error)
}

// admittedTx pairs a transaction with the timestamp from when it entered the
// pipeline (STEP 5), so the timestamp can be propagated lock-free through the
// endorsed channel all the way to batchLoop.
//
// Enqueue is the only way in, so every transaction here is starting for the
// first time. A retry never passes through: it keeps its entry and its graph
// node and goes straight back onto the ready list (see retry), which is also
// what restarts its metrics window, via Dequeue.
type admittedTx struct {
	tx         *types.Transaction
	enqueuedAt time.Time
}

// endorsedTx carries a transaction's proto payload together with the timestamp
// from when it was first admitted (STEP 5), so batchLoop can measure the full
// endorse+batch leg (STEP 5→8) without touching q.tracked.
type endorsedTx struct {
	proto      *servicepb.TxWithRef
	enqueuedAt time.Time
}

// trackedTx is one transaction between Enqueue and Complete.
//
// node is nil until the manager releases it. Feeding a node back is what
// unblocks its dependents, so it is kept for the whole lifetime rather than
// dropped at Dequeue, and cleared once fed back so it cannot be sent twice.
type trackedTx struct {
	tx      *types.Transaction
	node    *dependencygraph.TransactionNode
	readyAt time.Time // STEP 9: when the dep manager released it as clash-free

	// next is the rest of this transaction's forest, started once it is handed back.
	next dependencygraph.TxNodeBatch

	// end is the endorsement submitToManager made, kept while endorsed so that
	// processTx need not execute the transaction again; see ReusableEndorsement.
	// readSeq is the commitSeq it was executed at.
	end      sdk.Endorsement
	endorsed bool
	readSeq  uint64
	reads    []string
	writes   []string

	// attemptID is the Fabric tx id of the attempt this entry last handed to the
	// batch submitter, empty if it has handed over none. It is what makes a
	// conflict attributable: a committed block names the attempt that produced it,
	// and only that attempt's outcome is this entry's to act on.
	//
	// dequeued says a worker has taken the current attempt. It carries no decision
	// of its own: it only distinguishes an entry that has submitted nothing
	// because nothing has started it from one whose attempt is being endorsed
	// right now, and staleConflict abstains on the second rather than judging a
	// conflict it cannot yet attribute.
	attemptID string
	dequeued  bool

	// retries counts the MVCC conflicts this transaction has been re-executed
	// for. It survives because the tracked entry does: a retried transaction is
	// never untracked, which also keeps IsPending answering across attempts.
	retries int

	// restartMetrics asks Dequeue to start a fresh per-tx metrics window: the
	// conflicted attempt already went through ObserveTxComplete, which deletes
	// the timestamps, so without this a retry records no latency at all.
	restartMetrics bool
}

// staleConflict reports whether a conflict stamped with blockTxID demonstrably
// belongs to some attempt other than this entry's own, so that acting on it
// would schedule a transaction that is already scheduled.
//
// It only ever answers true when it can prove the mismatch, because the two
// errors are not symmetric. A conflict wrongly treated as ours costs a
// duplicate attempt: wasteful, loud, and self-limiting. A conflict wrongly
// treated as somebody else's leaves the entry pending forever while it holds
// the graph node that gates every transaction queued behind its keys -- a
// silent stall of a whole dependency chain. So every uncertain case falls
// through to the retry that predates attribution, and only certainty skips.
func (t *trackedTx) staleConflict(blockTxID string) bool {
	if t.attemptID == "" {
		if t.dequeued {
			// A worker holds this attempt but has not submitted it yet: it is being
			// endorsed, or waiting on the endorsement channel. We cannot attribute
			// the conflict, so fall through to the retry that predates attribution.
			// Also the state a queue driven without a gateway is permanently in,
			// since nothing calls RecordAttempt there, which is why it is not an
			// alarm.
			depGraphLogger.Debugf(
				"DepGraphQueue.staleConflict() tx %s has no submitted attempt to compare against",
				t.tx.Hash().Hex())
			return false
		}
		// Nothing has even started this entry's attempt, so no committed block can
		// be reporting on it.
		return true
	}
	if blockTxID == "" {
		// Unreachable in a debug build: reaching here needs attemptID set, which
		// only RecordAttempt does and only once the gateway is serving, and Handle
		// stops a live debug build on a block that names no attempt. Not removable
		// for that reason, though: DebugPanic is a no-op under -tags release, so a
		// release build reaches here, and without this branch the comparison below
		// would read "" as a mismatch and call the conflict somebody else's. That
		// parks the entry forever holding the node its dependents are queued
		// behind -- a silent stall rather than the wasted retry this returns. The
		// branch is the release-mode fallback, not a second guard.
		msg := fmt.Sprintf(
			"DepGraphQueue.staleConflict() tx %s: the conflict names no attempt, so it cannot be "+
				"attributed to one", t.tx.Hash().Hex())
		depGraphLogger.Error(msg)
		fc.DebugPanic(msg)
		// Release build: fall back to the behaviour that predates attribution.
		return false
	}
	return blockTxID != t.attemptID
}

// DepGraphQueue is a TxQueueInterface backed by the committer's dependency
// manager, so two transactions touching the same key are never in flight at
// once.
//
// Enqueue endorses for a read-write set and hands it to the manager, Dequeue
// serves whatever the manager says is clash free, and Handle tells the manager
// what committed, which is what releases the rest.
//
// Fabric-X only. The manager schedules on applicationpb namespaces, which is
// what a fabric-x endorsement carries; a classic Fabric endorsement carries a
// different message entirely, which submitToManager rejects.
//
// Persistence: in-memory only, like the queues it replaces.
type DepGraphQueue struct {
	incoming  chan *dependencygraph.TransactionBatch
	outgoing  chan []dependencygraph.ExecutionLevels
	validated chan dependencygraph.TxNodeBatch
	admitted  chan admittedTx
	endorsed  chan endorsedTx

	// batchID is owned by the batcher goroutine alone. The manager needs
	// batches to arrive in strictly increasing order, which one sender gives
	// for free and concurrent senders cannot: numbering and sending are not
	// atomic together, so a worker descheduled between the two lets a later
	// batch overtake an earlier one and the constructor spins forever.
	batchID uint64

	// metrics is the manager's own registry.
	metrics *monitoring.Provider

	endorseWorkers int
	batchThreshold int
	batchTimeout   time.Duration
	maxMVCCRetries int

	mu      sync.RWMutex
	cond    *sync.Cond
	ready   []*types.Transaction
	tracked map[common.Hash]*trackedTx
	done    bool

	// live is false until GoLive, which App.goLive calls once the synchronizer has
	// caught up. So a block handled while it is false is one this process is
	// catching up on, carrying transactions it never accepted, and an untracked
	// conflict there is not a transaction anyone lost.
	live atomic.Bool

	// commitSeq counts the blocks Handle has seen. lastWrite maps each key a
	// tracked transaction wrote in the last reuseWindow blocks to the commitSeq
	// of that write; recent lists each of those blocks' keys, so a block's
	// entries can be dropped once it falls out of the window. commitSeq is
	// written under mu but atomic, so submitToManager can read it without
	// contending for mu.
	commitSeq atomic.Uint64
	lastWrite map[string]uint64
	recent    [reuseWindow][]string

	// Statistics
	total   int
	invalid int

	// endorser is written once by Bind, which then starts the workers that read
	// it. Starting them after the write is the happens-before, so no lock.
	endorser txEndorser

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce func()
}

// NewDepGraphQueue starts the dependency manager and the goroutines feeding it.
// cfg may be nil, in which case all fields fall back to built-in defaults.
// Bind must be called before the first Enqueue.
func NewDepGraphQueue(cfg *config.DepGraphQueue) *DepGraphQueue {
	if cfg == nil {
		cfg = &config.DepGraphQueue{}
	}
	endorseWorkers := positiveOrDefault("EndorseWorkers", cfg.EndorseWorkers, defaultEndorseWorkers)
	chanSize := positiveOrDefault("ChanSize", cfg.ChanSize, defaultChanSize)
	waitingTxsLimit := positiveOrDefault("WaitingTxsLimit", cfg.WaitingTxsLimit, defaultWaitingTxsLimit)
	batchThreshold := positiveOrDefault("BatchThreshold", cfg.BatchThreshold, defaultBatchThreshold)
	batchTimeout := positiveOrDefault("BatchTimeout", cfg.BatchTimeout, defaultBatchTimeout)
	maxMVCCRetries := positiveOrDefault("MaxMVCCRetries", cfg.MaxMVCCRetries, defaultMaxMVCCRetries)

	// Legal but slow, so it is worth saying out loud rather than validating away:
	// the manager takes a batch once one slot is free and then subtracts the whole
	// batch, so a limit under the threshold admits one batch at a time and waits
	// for it to drain before looking at the next.
	if waitingTxsLimit < batchThreshold {
		depGraphLogger.Warnf(
			"DepGraphQueue: WaitingTxsLimit %d is below BatchThreshold %d, so batches will be admitted one at a time",
			waitingTxsLimit, batchThreshold)
	}

	q := &DepGraphQueue{
		incoming:       make(chan *dependencygraph.TransactionBatch, chanSize),
		outgoing:       make(chan []dependencygraph.ExecutionLevels, chanSize),
		validated:      make(chan dependencygraph.TxNodeBatch, chanSize),
		admitted:       make(chan admittedTx, chanSize),
		endorsed:       make(chan endorsedTx, chanSize),
		tracked:        make(map[common.Hash]*trackedTx),
		lastWrite:      make(map[string]uint64),
		endorseWorkers: endorseWorkers,
		batchThreshold: batchThreshold,
		batchTimeout:   batchTimeout,
		maxMVCCRetries: maxMVCCRetries,
	}
	q.cond = sync.NewCond(&q.mu)
	q.ctx, q.cancel = context.WithCancel(context.Background())
	q.closeOnce = sync.OnceFunc(q.shutdown)

	// Required, not optional: newPerformanceMetrics calls straight through to
	// the provider, so a nil one panics on construction.
	q.metrics = monitoring.NewProvider()

	mgr := dependencygraph.NewConflictSetManager(&dependencygraph.ConflictSetParameters{
		IncomingTxs:                 q.incoming,
		OutgoingDepFreeConflictSets: q.outgoing,
		IncomingCompletedTxs:        q.validated,
		NumOfLocalDepConstructors:   1,
		WaitingTxsLimit:             waitingTxsLimit,
		// No sampling interval since committer v1.0.6: the manager reports its
		// queue sizes on scrape rather than from a ticker of its own, so the
		// QueueMonitorSamplingTime this used to need is gone.
		PrometheusMetricsProvider: q.metrics,
	})

	q.wg.Go(func() { mgr.Run(q.ctx) })
	q.wg.Go(q.drainReleased)
	return q
}

// GoLive marks the queue as serving client traffic. App.goLive is the only
// caller, and marks Chain live in the same breath, that being the same instant:
// before it, a committed block is one this process is replaying into state that
// had not seen it, so an untracked conflict in one belongs to that history rather
// than to a transaction this gateway submitted and lost. reportUntrackedConflict
// is what reads the flag.
//
// A queue nobody tells stays not-live, which is the right default: with no client
// behind it, no client can have lost anything. That is how the unit tests drive
// it; the integration harness calls this itself, next to Chain's, having no
// channel to replay.
func (q *DepGraphQueue) GoLive() { q.live.Store(true) }

// Bind supplies the endorsement client and starts the goroutines that use it.
// It is separate from the constructor because BuildGateway only creates the
// client after the queue.
//
// The workers start here rather than in the constructor so that the endorser is
// written before the goroutines that read it exist. That ordering is what makes
// the field safe to read without a lock.
func (q *DepGraphQueue) Bind(e txEndorser) {
	depGraphLogger.Infof("DepGraphQueue.Bind() starting %d endorse workers", q.endorseWorkers)
	q.endorser = e

	for range q.endorseWorkers {
		q.wg.Go(q.endorseLoop)
	}
	q.wg.Go(q.batchLoop)
}

// Enqueue accepts a transaction for scheduling. It must not block: the nonce
// gate calls it while holding its own write lock, so the endorsement happens on
// an endorse worker rather than here.
func (q *DepGraphQueue) Enqueue(tx *types.Transaction) error {
	hash := tx.Hash()
	depGraphLogger.Debugf("DepGraphQueue.Enqueue() called with tx %s", hash.Hex())

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.done {
		depGraphLogger.Warnf("DepGraphQueue.Enqueue() tx %s rejected: queue is closed", hash.Hex())
		return domain.ErrQueueClosed
	}
	if _, dup := q.tracked[hash]; dup {
		depGraphLogger.Warnf("DepGraphQueue.Enqueue() tx %s rejected: already tracked", hash.Hex())
		return domain.ErrTransactionAlreadyPending
	}

	// STEP 5: tx lands in the admitted channel – stamp the ingress time on the
	// admittedTx so it flows lock-free to batchLoop without ever re-reading q.tracked.
	if !q.admit(tx, &trackedTx{tx: tx}) {
		// Blocking is not an option: the nonce gate holds its own lock while
		// calling us. The caller reports it, and the client can retry.
		msg := fmt.Sprintf("DepGraphQueue.Enqueue() tx %s rejected: admitted channel full", hash.Hex())
		depGraphLogger.Error(msg)
		fc.DebugPanic(msg)
		return domain.ErrQueueFull
	}
	return nil
}

// admit starts a transaction down the pipeline: tracked under t, then handed to
// the endorse workers. Enqueue is its only caller, so every transaction it
// admits is starting for the first time; a retry keeps its entry and its node
// and goes back onto the ready list instead.
//
// It never blocks, and reports whether the channel had room: Enqueue holds the
// nonce gate's write lock while calling, so it cannot wait on a channel it is
// not draining. A refusal becomes domain.ErrQueueFull, which the client can act
// on by resubmitting.
//
// Tracking before the hand-off is safe only because the caller holds q.mu: an
// endorse worker can pick the transaction up the moment it is sent, and
// keepEndorsement takes q.mu to store what it produces, discarding it silently
// for a transaction the queue does not track. The lock keeps the worker out
// until the entry is there.
//
// A failed send removes the entry again, because nothing reaps q.tracked: an
// entry never handed over would answer IsPending for the life of the process and
// count against InFlight, with nothing ever going to execute it.
//
// Caller must hold q.mu.
func (q *DepGraphQueue) admit(tx *types.Transaction, t *trackedTx) bool {
	hash := tx.Hash()
	q.tracked[hash] = t

	metrics.Default().SetQueue(metrics.QueueDepgraphAdmitted, len(q.admitted))
	select {
	case q.admitted <- admittedTx{tx: tx, enqueuedAt: time.Now()}:
		return true
	default:
		delete(q.tracked, hash)
		return false
	}
}

// endorseLoop endorses admitted transactions and hands them to the manager.
func (q *DepGraphQueue) endorseLoop() {
	for {
		select {
		case <-q.ctx.Done():
			return
		case atx, ok := <-q.admitted:
			// STEP 6: tx dequeued from admitted – report remaining depth.
			if !ok {
				return
			}
			metrics.Default().SetQueue(metrics.QueueDepgraphAdmitted, len(q.admitted))
			q.submitToManager(atx)
		}
	}
}

// submitToManager endorses for a read-write set and hands the result to the
// batcher. A failure here drops the transaction: Enqueue has already returned,
// so, like a failed processTx, it is logged and the client can resubmit.
func (q *DepGraphQueue) submitToManager(atx admittedTx) {
	hash := atx.tx.Hash()
	depGraphLogger.Debugf("DepGraphQueue.submitToManager() endorsing tx %s", hash.Hex())

	seq := q.commitSeq.Load()

	// STEP 6→7 endorsement: measure how long the endorser call takes.
	t6 := time.Now()
	end, err := q.endorser.ExecuteTransaction(q.ctx, atx.tx)
	metrics.Default().ObserveStep(metrics.StepEndorse, time.Since(t6))
	if err != nil {
		metrics.Default().EndorseErrors.Inc()
		depGraphLogger.Errorf("endorse tx %s: %v", hash.Hex(), err)
		q.drop(hash)
		return
	}

	// The endorser and this queue disagree about the wire format; retrying cannot fix it.
	content, err := txContent(end)
	if err != nil {
		msg := fmt.Sprintf("DepGraphQueue.submitToManager() read-write set for tx %s: %v", hash.Hex(), err)
		depGraphLogger.Error(msg)
		q.drop(hash)
		fc.DebugPanic(msg)
		return
	}
	q.keepEndorsement(hash, seq, end, content)

	// STEP 7: tx endorsed – carry enqueuedAt through to batchLoop via the
	// endorsed channel; no lock needed, the timestamp came from our own struct.
	metrics.Default().SetQueue(metrics.QueueDepgraphEndorsed, len(q.endorsed))
	select {
	case q.endorsed <- endorsedTx{
		proto: &servicepb.TxWithRef{
			Ref:     &committerpb.TxRef{TxId: txRefID(hash)},
			Content: content,
		},
		enqueuedAt: atx.enqueuedAt,
	}:
		depGraphLogger.Debugf("DepGraphQueue.submitToManager() tx %s queued for batching", hash.Hex())
	case <-q.ctx.Done():
		depGraphLogger.Errorf("failed to queue tx %s for batching: context done: %v", hash.Hex(), q.ctx.Err())
		q.drop(hash)
	}
}

// batchLoop is the only sender to the manager, which is what keeps batch ids in
// order without a lock. It packs whatever the endorse workers produce, sending
// at the threshold or on the timeout so a thin stream is not held up.
func (q *DepGraphQueue) batchLoop() {
	ticker := time.NewTicker(q.batchTimeout)
	defer ticker.Stop()

	pending := make([]endorsedTx, 0, q.batchThreshold)
	flush := func() {
		if len(pending) == 0 {
			return
		}
		// Ids start at 1: the constructor spins on CompareAndSwap(id-1, id)
		// against a zero-valued atomic, so a batch numbered 0 never lands.
		q.batchID++
		protos := make([]*servicepb.TxWithRef, len(pending))
		now8 := time.Now()
		for i, etx := range pending {
			protos[i] = etx.proto
			// STEP 8: record the endorse+batch leg duration (STEP 5→8) using the
			// timestamp carried directly on the struct — no lock needed.
			if !etx.enqueuedAt.IsZero() {
				metrics.Default().ObserveStep(metrics.StepDepgraphPreSubmit, now8.Sub(etx.enqueuedAt))
			}
		}
		batch := &dependencygraph.TransactionBatch{ID: q.batchID, Txs: protos}
		depGraphLogger.Debugf("DepGraphQueue.batchLoop() sending batch id=%d with %d txs to dependency manager", batch.ID, len(batch.Txs))
		metrics.Default().SetQueue(metrics.QueueDepgraphIncoming, len(q.incoming))
		select {
		case q.incoming <- batch:
			depGraphLogger.Debugf("DepGraphQueue.batchLoop() batch id=%d sent to dependency manager", batch.ID)
		case <-q.ctx.Done():
			depGraphLogger.Warnf("failed to send batch id=%d to dependency manager: context done: %v", batch.ID, q.ctx.Err())
		}
		pending = pending[:0]
	}

	for {
		select {
		case <-q.ctx.Done():
			return
		case etx := <-q.endorsed:
			pending = append(pending, etx)
			if len(pending) >= q.batchThreshold {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// drainReleased moves clash-free transactions to the ready list. The node is
// kept: feeding it back later is what releases whatever waited on it.
func (q *DepGraphQueue) drainReleased() {
	for {
		select {
		case <-q.ctx.Done():
			return
		case sets, ok := <-q.outgoing:
			// STEP 9: tx released by the dep manager as clash-free – report the
			// remaining depth of the outgoing channel.
			if !ok {
				return
			}
			metrics.Default().SetQueue(metrics.QueueDepgraphOutgoing, len(q.outgoing))
			depGraphLogger.Debugf("DepGraphQueue.drainReleased() received %d conflict sets from dependency manager", len(sets))
			q.markReady(flattenLevels(sets))
		}
	}
}

// flattenLevels joins each conflict set's levels, in order, into one forest.
func flattenLevels(sets []dependencygraph.ExecutionLevels) []dependencygraph.TxNodeBatch {
	forests := make([]dependencygraph.TxNodeBatch, 0, len(sets))
	for _, levels := range sets {
		var forest dependencygraph.TxNodeBatch
		for _, level := range levels {
			forest = append(forest, level...)
		}
		forests = append(forests, forest)
	}
	return forests
}

// markReady starts each released forest. Its members conflict, so they run one at
// a time, in the order given: the next starts once the previous is handed back.
func (q *DepGraphQueue) markReady(forests []dependencygraph.TxNodeBatch) {
	q.mu.Lock()
	orphans, unexpected := q.startForests(forests)
	q.mu.Unlock()

	q.release(orphans)
	debugPanicAll(unexpected)
}

// startForests makes the first runnable member of each forest ready and keeps the
// rest on it. Members it cannot run are returned to hand back, or their dependents
// wait forever. Caller must hold q.mu.
func (q *DepGraphQueue) startForests(forests []dependencygraph.TxNodeBatch) (orphans dependencygraph.TxNodeBatch, unexpected []string) {
	readyAt := time.Now()
	started := false
	for _, forest := range forests {
		for i, node := range forest {
			id := node.VerifierTx.GetRef().GetTxId()
			hash, ok := hashFromTxRefID(id)
			if !ok {
				// Only this queue sets TxId, so the manager and the queue disagree about the reference.
				msg := fmt.Sprintf("DepGraphQueue.startForests() unrecognised tx ref %q received from dependency manager", id)
				depGraphLogger.Error(msg)
				unexpected = append(unexpected, msg)
				orphans = append(orphans, node)
				continue
			}
			t, tracked := q.tracked[hash]
			if !tracked {
				depGraphLogger.Warnf("DepGraphQueue.startForests() tx %s node received from dependency manager but not tracked", hash.Hex())
				orphans = append(orphans, node)
				continue
			}
			// startForests and retry are the only two ways onto the ready list, and retry
			// clears the finished attempt's identity itself, so anything started here is
			// starting for the first time -- fresh from Enqueue, or a forest member parked
			// behind a sibling -- and carries no attempt state. Finding some means the
			// manager has released one entry twice, or a retried transaction re-entered it.
			//
			// Starting it anyway is the one thing that must not happen: attempt state says
			// this transaction has been on the ready list before and is most likely in
			// flight now, so a second copy is exactly the duplicate attribution exists to
			// prevent. The node goes back instead, the way an untracked one does, which is
			// what frees the dependents. The entry is left without a node, so a later
			// conflict for it reaches the MVCC-UNSTARTED case in untrackOrRetry and
			// schedules nothing, and a later commit untracks it with nothing left to hand
			// back. Its attempt state is left alone rather than cleared: nothing reads it
			// again, and it is the only evidence of what happened.
			if t.attemptID != "" || t.dequeued {
				msg := fmt.Sprintf(
					"DepGraphQueue.startForests() tx %s is being started with attempt state already "+
						"on it (attemptID=%q dequeued=%v), so it has been on the ready list before; its "+
						"node is being handed back rather than started a second time",
					hash.Hex(), t.attemptID, t.dequeued)
				depGraphLogger.Error(msg)
				unexpected = append(unexpected, msg)
				orphans = append(orphans, node)
				continue
			}
			// STEP 9: stamp when the dep manager released this tx.
			t.node, t.readyAt, t.next = node, readyAt, forest[i+1:]
			q.ready = append(q.ready, t.tx)
			started = true
			depGraphLogger.Debugf("DepGraphQueue.startForests() tx %s marked ready", hash.Hex())
			break
		}
	}
	if started {
		q.cond.Broadcast()
	}
	return orphans, unexpected
}

// debugPanicAll reports each unexpected state, after the caller has released its lock.
func debugPanicAll(msgs []string) {
	for _, msg := range msgs {
		fc.DebugPanic(msg)
	}
}

// Dequeue blocks until the manager releases a transaction, or the queue closes.
//
// Taking the transaction off the ready list here is what keeps that list free of
// duplicates, so nothing has to guard against them. Only processTx submits, and
// it runs after Dequeue, so one still on the list has not been submitted — and
// under the single-gateway assumption a block only carries transactions this
// gateway submitted. So no commit or conflict can arrive for a transaction
// waiting on the list, and markReady and reschedule cannot find one present.
func (q *DepGraphQueue) Dequeue() (*types.Transaction, bool) {
	depGraphLogger.Debugf("DepGraphQueue.Dequeue() called")

	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.ready) == 0 && !q.done {
		q.cond.Wait()
	}
	if len(q.ready) == 0 {
		depGraphLogger.Debugf("DepGraphQueue.Dequeue() returning false (closed)")
		return nil, false
	}

	tx := q.ready[0]
	q.ready[0] = nil
	q.ready = q.ready[1:]

	// STEP 10 (DepGraphQueue): measure how long the tx waited in the ready list
	// after the dep manager released it (STEP 9→10), and report ready-list depth.
	if t, ok := q.tracked[tx.Hash()]; ok {
		// A worker now owns this attempt, which is what makes a conflict for it
		// plausible. See staleConflict.
		t.dequeued = true
		if !t.readyAt.IsZero() {
			metrics.Default().ObserveStep(metrics.StepDepgraphPostRelease, time.Since(t.readyAt))
		}
		if t.restartMetrics {
			t.restartMetrics = false
			metrics.Default().TrackTxStart(tx.Hash())
		}
	}
	metrics.Default().SetQueue(metrics.QueueTxReady, len(q.ready))

	depGraphLogger.Debugf("DepGraphQueue.Dequeue() returning tx %s", tx.Hash().Hex())
	return tx, true
}

// RecordAttempt notes the Fabric tx id of the attempt just handed to the batch
// submitter, which is what lets a later conflict be attributed to it.
// Gateway.recordAttempt calls it immediately before submitting, so the record is
// never later than the envelope it names.
//
// An untracked hash is normal and ignored: the state-priming RPCs submit without
// ever enqueueing, and a transaction can be completed while its endorsement is
// still in the submitter's channel.
func (q *DepGraphQueue) RecordAttempt(hash common.Hash, fabricTxID string) {
	if fabricTxID == "" {
		// Unreachable in a debug build, where Gateway.fabricTxID has already stopped
		// on an attempt with no id. Kept as a precondition on an exported method
		// rather than for its effect: removing it would change nothing, since writing
		// "" is the same as not writing at all, so this is the assertion and not the
		// handling. What it buys is that the queue states its own contract -- an
		// attempt has a name -- independently of the one caller that currently
		// honours it, and that a caller arriving by some other route cannot silently
		// switch attribution off for an entry.
		msg := fmt.Sprintf(
			"DepGraphQueue.RecordAttempt() tx %s: the attempt being submitted has no Fabric tx id",
			hash.Hex())
		depGraphLogger.Error(msg)
		fc.DebugPanic(msg)
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if t, ok := q.tracked[hash]; ok {
		t.attemptID = fabricTxID
	}
}

// IsPending reports a transaction the queue still tracks.
func (q *DepGraphQueue) IsPending(txHash common.Hash) *types.Transaction {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if t, ok := q.tracked[txHash]; ok {
		return t.tx
	}
	return nil
}

// InFlight is how many transactions the queue still tracks.
func (q *DepGraphQueue) InFlight() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.tracked)
}

// Complete drops a transaction from tracking and tells the manager it is done.
// A submission that failed never reaches a block, so without this anything
// waiting on it would wait forever.
func (q *DepGraphQueue) Complete(hash common.Hash) {
	depGraphLogger.Debugf("DepGraphQueue.Complete() called with tx %s", hash.Hex())
	q.mu.Lock()
	nodes, unexpected := q.settle([]common.Hash{hash})
	q.mu.Unlock()
	q.release(nodes)
	debugPanicAll(unexpected)
}

// untrack forgets one transaction, returning the node it still owes the manager
// and the rest of the forest it was holding. The node is what releases whatever
// queued behind it; the remainder is the members parked on this transaction
// because they clash with it, which only settle may start. Clearing both is what
// makes a second call a no-op.
//
// An untracked hash is normal on both paths, so do not make this an error or a
// debug-panic. Complete is documented to accept one, and reaches it when a
// submission fails for a transaction already committed or completed. A committed
// block can carry one whose entry is already gone, or one this queue never
// submitted at all: every block in the namespace comes through untrackOrRetry,
// including those the hardhat state RPCs produce (setBalance, setCode,
// setStorageAt), which write state directly instead of calling Enqueue -- which
// alone makes this branch routine in the gateway/app tests.
//
// Caller must hold q.mu.
func (q *DepGraphQueue) untrack(hash common.Hash) (dependencygraph.TxNodeBatch, dependencygraph.TxNodeBatch) {
	t, ok := q.tracked[hash]
	if !ok {
		depGraphLogger.Debugf("DepGraphQueue.untrack() tx %s is not tracked", hash.Hex())
		return nil, nil
	}
	delete(q.tracked, hash)
	next := t.next
	t.next = nil
	if t.node == nil {
		return nil, next
	}
	node := t.node
	t.node = nil
	return dependencygraph.TxNodeBatch{node}, next
}

// settle finishes a set of transactions: each is untracked, the node it owed is
// collected to hand back, and the next member of its forest is started.
//
// The next members start only after every hash is untracked, which is what makes
// a forest whose members commit in the same block behave: a member parked behind
// one of them is handed back rather than started, because by then its own
// transaction is gone from q.tracked and startForests finds nothing to run it
// on. Settling one hash at a time would start it instead, and the manager would
// be waiting on a node that is already on its way back.
//
// Members that cannot be started come back as orphans, folded into the nodes to
// release: nothing will run them, so holding them would strand their dependents
// for good. The unexpected states they report are the caller's to debug-panic on
// once it is off the lock.
//
// Caller must hold q.mu.
func (q *DepGraphQueue) settle(hashes []common.Hash) (dependencygraph.TxNodeBatch, []string) {
	var nodes dependencygraph.TxNodeBatch
	var rest []dependencygraph.TxNodeBatch
	for _, hash := range hashes {
		node, next := q.untrack(hash)
		nodes = append(nodes, node...)
		if len(next) > 0 {
			rest = append(rest, next)
		}
	}
	orphans, unexpected := q.startForests(rest)
	return append(nodes, orphans...), unexpected
}

// Handle tells the manager which transactions committed. Rejected ones go back
// too: either way they are no longer in flight, and holding one back strands
// everything behind it. The whole block goes in one pass, under one lock.
//
// An MVCC-rejected transaction is the one exception: another writer reached one
// of its keys first, so instead of being untracked it is executed again, up to
// maxMVCCRetries times. Its node still goes back to the manager, since the
// attempt that conflicted is no longer in flight and whatever queued behind it
// must be let go.
func (q *DepGraphQueue) Handle(_ context.Context, block *domain.Block) error {
	depGraphLogger.Debugf("DepGraphQueue.Handle() called with block containing %d txs", len(block.Transactions))
	if len(block.Transactions) == 0 {
		return nil
	}

	outcomes := make([]txOutcome, 0, len(block.Transactions))
	for _, tx := range block.Transactions {
		// Every committed transaction names the attempt that produced it, on both
		// paths a block can arrive by: the delivery parser reads the id out of the
		// envelope's channel header, and the notification stream out of the
		// committer's own transaction reference. So an empty one is never a
		// transaction that went badly -- it means a block path is broken, or a block
		// was synthesized without one -- and attribution has nothing to work with.
		// Asserted for every transaction rather than only for conflicts, so a broken
		// path is caught on the first block instead of the first conflict.
		//
		// Only once the queue is live. Before that these are catch-up blocks, carrying
		// transactions this process never submitted and ids it never minted, and a
		// ledger with a long history would otherwise take the gateway down on startup
		// -- the same reason reportUntrackedConflict stays quiet until then.
		if q.live.Load() && tx.FabricTxID == "" {
			msg := fmt.Sprintf(
				"DepGraphQueue.Handle() tx %s in block %d carries no Fabric tx id, so no conflict "+
					"for it could be attributed to an attempt",
				common.BytesToHash(tx.TxHash).Hex(), block.BlockNumber)
			depGraphLogger.Error(msg)
			fc.DebugPanic(msg)
		}

		// Counts attempts, not transactions: a retried one is counted again when
		// its next attempt commits. Stats is a benchmarking aid (see its TODO),
		// and an attempt is the thing the committer actually saw.
		q.total++
		if tx.Status == 0 {
			q.invalid++
		}
		// One outcome per Fabric attempt, not per Ethereum transaction: collapsing a
		// block's repeated attempts of one hash needs the entry each names, so it
		// happens in resolveOutcomes under the lock rather than here.
		outcomes = append(outcomes, txOutcome{
			hash: common.BytesToHash(tx.TxHash),
			// Only an MVCC conflict is worth another attempt. A bad signature, a
			// malformed envelope or a duplicate id would fail the same way again.
			conflicted: tx.FabricTxStatus == blocks.StatusMVCCConflict,
			tx:         tx.ToEthTx(),
			from:       common.BytesToAddress(tx.FromAddress),
			fabricTxID: tx.FabricTxID,
		})
	}

	// Each error is a state that should not arise: a conflict this queue can no
	// longer do anything useful about. Panicking here rather than inside keeps
	// q.mu out of it, the way markReady does.
	for _, err := range q.untrackOrRetry(block.Transactions, outcomes, block.BlockNumber) {
		fc.DebugPanic(err.Error())
	}
	return nil
}

// txOutcome is one transaction's fate in a committed block, as Handle reads it
// off the block before taking the lock.
//
// tx is the decoded Ethereum transaction and is nil if the raw bytes would not
// decode. Nothing schedules work from it: it is kept so that
// reportUntrackedConflict can name the nonce the client has to resubmit, which
// is the only actionable fact about a transaction the queue has no entry for.
// from comes off the block rather than a signer recovery, so it is reportable
// even when tx is nil.
type txOutcome struct {
	hash       common.Hash
	conflicted bool
	tx         *types.Transaction
	from       common.Address
	// fabricTxID names the attempt that produced this outcome. Both block paths
	// populate it: delivery reads it from the envelope's channel header, and
	// notification from the committer's own tx reference.
	fabricTxID string
}

// untrackOrRetry resolves every transaction in a committed block: each is either
// finished — untracked, with its node handed back so its dependents go — or put
// up for another attempt. It owns both, the lock they need, and the two ways a
// retry is scheduled, so Handle has nothing left to decide.
//
// committed is the block as it arrived, which recordCommitted needs: it reads the
// write sets of the entries this pass is about to forget, so it runs first and
// under the same lock.
//
// outcomes arrives one per Fabric attempt and is collapsed to at most one per
// hash by resolveOutcomes, which runs first and under the same lock. Every arm
// below reads and then deletes the same map entry, so a second outcome for a
// hash already resolved in this pass would be judged against an entry this loop
// has changed. That is why the collapse is a precondition rather than something
// this loop could defend itself against: which of two outcomes is authoritative
// is not a question the order they arrive in answers.
//
// It returns one error per state that should not have arisen, for the caller to
// debug-panic on once it is off the lock. Takes q.mu itself.
func (q *DepGraphQueue) untrackOrRetry(
	committed []domain.Transaction, outcomes []txOutcome, blockNum uint64,
) []error {
	var errs []error

	q.mu.Lock()
	q.recordCommitted(committed)
	// At most one outcome per transaction from here on, which every arm of the
	// switch below depends on; see resolveOutcomes.
	outcomes = q.resolveOutcomes(outcomes, blockNum)
	// Collected rather than settled one at a time, because a forest whose
	// members commit in the same block depends on the whole pass finishing
	// first (see settle).
	finished := make([]common.Hash, 0, len(outcomes))
	for _, o := range outcomes {
		// Each case answers one question: is this transaction still ours after
		// this block? A transaction awaiting another attempt is, and keeps its
		// node so its dependents stay held. Anything else is untracked, handing
		// the node back to free whatever queued behind it. err is non-nil only
		// for a state that should not have arisen.
		var pending bool
		var err error
		switch {
		case !o.conflicted:
			// Finished: committed, or failed in a way another attempt cannot fix.
		case q.done:
			// Shutting down; starting an attempt nothing will finish is pointless.
		case q.tracked[o.hash] == nil:
			// Conflicted with no entry behind it (a nil value is a missing key),
			// so there is nothing to retry from: the entry is what would carry a
			// retry across attempts. Final, therefore, and reported rather than
			// rescheduled -- see reportUntrackedConflict for why rebuilding an
			// entry here was worse than losing the transaction.
			//
			// The case itself must stay even though it schedules nothing: every
			// arm below dereferences this same map value, retry included.
			//
			// It reports no error, unlike giveUp below: reaching it does not imply
			// a broken invariant -- a restart or an ambiguous submit failure gets
			// here too -- so there is nothing for Handle to panic on.
			q.reportUntrackedConflict(o, blockNum)
		case q.tracked[o.hash].node == nil:
			// Conflicted and tracked, but holding no node. Only startForests hands a node
			// out, so this queue has not started this transaction -- and yet an attempt
			// for it has already reached a block, which is why nothing is scheduled here.
			//
			// Every failure path in submitToManager calls drop, which untracks, so a
			// tracked entry without a node is never idle: it is either still travelling
			// towards the dependency manager, or waiting for the manager to release the
			// key it clashes on. Either way something will run it.
			//
			// That is what separates this from the case above. There the entry is gone,
			// so there is nothing to retry from and the transaction is final. Here one
			// exists and its own attempt is still to come, so the conflict needs no
			// action -- and retrying would actively break it. retry appends to the ready
			// list, and markReady appends again when the manager releases the node,
			// leaving two copies of one transaction for two workers to submit. It would
			// also charge this entry's budget for a conflict its attempt did not produce.
			//
			// Reachable without a second writer on the namespace: Complete after an
			// ambiguous submit failure untracks an entry whose envelope is still on its
			// way to a block, the client resubmits, and the fresh entry is tracked but
			// unreleased when the earlier attempt's conflict arrives. A legitimate
			// state, so it is logged rather than treated as one that should not arise.
			pending = true
			metrics.Default().TxMVCCUnattributed.Inc()
			depGraphLogger.Warnf(
				"[MVCC-UNSTARTED] tx %s conflicted in block %d but this queue has not started "+
					"it yet, so the conflict belongs to an earlier attempt; this entry keeps its "+
					"place and nothing further is scheduled. Most likely its earlier attempt was "+
					"still unresolved when the client resubmitted it",
				o.hash.Hex(), blockNum)
		default:
			// Conflicted, tracked, and started: another attempt if the budget allows.
			pending = q.retry(o.hash)
			if !pending {
				err = q.giveUp(o, blockNum)
			}
		}

		if err != nil {
			errs = append(errs, err)
		}
		if !pending {
			finished = append(finished, o.hash)
		}
	}
	nodes, unexpected := q.settle(finished)
	q.mu.Unlock()

	depGraphLogger.Debugf("DepGraphQueue.untrackOrRetry() releasing %d nodes (block txs=%d)", len(nodes), len(outcomes))
	q.release(nodes)
	debugPanicAll(unexpected)
	return errs
}

// resolveOutcomes collapses a block's outcomes to at most one per Ethereum
// transaction, which is the precondition untrackOrRetry's loop depends on.
//
// Two attempts of one transaction are not meant to be in flight together --
// Enqueue refuses a hash it already tracks -- but a submission whose failure was
// ambiguous leaves one envelope on its way to a block while the client's
// resubmission creates a second (see BatchSubmitter, which Completes on an error
// that can mean "sent, not accepted"), and a writer outside this gateway can
// send one at any time.
//
// Two gates, in this order, because the second depends on the first having run:
//
//   - A conflict is a fact about one envelope: it says that attempt lost MVCC,
//     and nothing about whether this entry's own attempt is still in flight. So
//     a conflicted outcome naming an attempt this entry did not submit is
//     dropped. It belongs here rather than in the loop below: if a sibling
//     outcome for the same hash gives up and untracks the entry first, a foreign
//     conflict still in the list would then find no entry and be reported as one
//     the bookkeeping lost -- a debug-panic for a state that never arose.
//
//   - A finished attempt then wins over a conflicted one. Finishing is a fact
//     about the transaction rather than the envelope -- the nonce is consumed and
//     the outcome is on the ledger -- so it is authoritative whichever attempt
//     produced it, and scheduling its conflicted sibling would re-execute
//     something already decided.
//
// Dropping foreign conflicts first is also what keeps the second gate honest: an
// entry has one outstanding attempt, so at most one conflicted outcome per hash
// survives the first gate, and the second never has to choose between two
// conflicts it has no way to tell apart.
//
// Caller must hold q.mu.
func (q *DepGraphQueue) resolveOutcomes(outcomes []txOutcome, blockNum uint64) []txOutcome {
	at := make(map[common.Hash]int, len(outcomes))
	resolved := make([]txOutcome, 0, len(outcomes))
	for _, o := range outcomes {
		if o.conflicted && q.foreignConflict(o) {
			metrics.Default().TxMVCCUnattributed.Inc()
			submitted := "none yet"
			if mine := q.tracked[o.hash].attemptID; mine != "" {
				submitted = strconv.Quote(mine)
			}
			depGraphLogger.Warnf(
				"[MVCC-STALE] tx %s conflicted in block %d as attempt %q, but the attempt this "+
					"entry submitted is %s, so the conflict belongs to an attempt already abandoned "+
					"and nothing is scheduled for it; most likely that earlier attempt reached an "+
					"orderer despite a submit failure and the client resubmitted it",
				o.hash.Hex(), blockNum, o.fabricTxID, submitted)
			continue
		}
		i, dup := at[o.hash]
		if !dup {
			at[o.hash] = len(resolved)
			resolved = append(resolved, o)
			continue
		}
		if resolved[i].conflicted && !o.conflicted {
			resolved[i] = o
		}
		kept := "finished"
		if resolved[i].conflicted {
			kept = "conflicted"
		}
		depGraphLogger.Warnf(
			"DepGraphQueue.resolveOutcomes() block %d carries more than one attempt of tx %s, "+
				"which is resolved once, as %s. Two attempts of one transaction are not meant to be "+
				"in flight together: either an ambiguous submit failure untracked one while the "+
				"client resubmitted it, or a writer outside this gateway is submitting to the "+
				"namespace, breaking the single-gateway assumption the dependency graph relies on",
			blockNum, o.hash.Hex(), kept)
	}
	return resolved
}

// foreignConflict reports whether a conflicted outcome demonstrably belongs to
// an attempt other than the one its entry has outstanding.
//
// It judges only what it can: an entry that exists and holds a node. That leaves
// the two states with a report of their own -- no entry at all, and an entry
// nothing has started -- to reach untrackOrRetry's switch and be logged there,
// rather than disappearing here. The comparison itself is staleConflict's, which
// abstains unless it can prove the mismatch.
//
// Caller must hold q.mu.
func (q *DepGraphQueue) foreignConflict(o txOutcome) bool {
	t := q.tracked[o.hash]
	if t == nil || t.node == nil {
		return false
	}
	return t.staleConflict(o.fabricTxID)
}

// retry schedules another execution attempt for a transaction that an MVCC
// conflict sent back, and reports whether the retry budget allowed one. Only a
// conflict reaches it, and only while the queue is running. Caller must hold
// q.mu.
//
// The transaction goes straight back onto the ready list and keeps the
// dependency-graph node it already has, along with any forest members parked on
// it: those clash with this transaction, so they must keep waiting until it
// reaches a final outcome, the same reason its dependents do. Both choices are
// deliberate, because both of the obvious alternatives are wrong.
//
// The node stays because it is what holds this transaction's dependents back.
// Handing it to the manager, as untrack does at a final outcome, would release
// everything queued behind this transaction's keys. But a conflict means
// precisely that this transaction has not written yet, so a dependent endorsed
// now would read a state missing this write and conflict for the same reason.
// The node goes back only at an outcome that really is final, which is untrack's
// job.
//
// Not re-entering the admitted channel is what makes keeping the node safe.
// Re-admitting would build a second node for the same transaction while the
// dependency detector still holds the first node's keys, which it releases only
// when that node is fed back to the manager. The second node would then wait on
// keys the first will never release, deadlocking this transaction and everything
// behind it.
//
// All of this holds only while the second execution touches the keys the first
// touched, since those are what the graph is still protecting. That is the
// assumption ReusableEndorsement documents: a key only a re-execution reaches is
// neither protected by the graph nor recorded in it.
//
// Nothing guards the append against duplicates, and what now makes that safe is
// the entry's own attempt id. The attempt that conflicted left the ready list
// when Dequeue served it, resolveOutcomes collapses a block's repeated attempts
// of one hash, and a second envelope conflicting in a later block is dropped
// before it ever reaches here, because the attempt it names is not the one this
// entry submitted: see resolveOutcomes and staleConflict.
//
// What remains uncovered is the window staleConflict deliberately abstains on.
// A worker holding an attempt it has not yet submitted has recorded no id to
// compare against, so a conflict arriving then is still treated as this entry's
// and still appends a second copy. Refusing here is not the fix, because a
// false return means "budget exhausted" and the caller turns that into giveUp,
// which drops the transaction and debug-panics.
//
// retry does not untrack, which keeps settle the only caller of untrack.
func (q *DepGraphQueue) retry(hash common.Hash) bool {
	t := q.tracked[hash]
	if t.retries >= q.maxMVCCRetries {
		return false
	}
	t.retries++
	// Clearing the endorsement is what makes the worker execute again: with
	// nothing to reuse, processTx falls through to ExecuteEthTx. The stored one
	// read state that has since been written, so it must not be submitted.
	t.end, t.endorsed = sdk.Endorsement{}, false
	// The attempt that conflicted is finished, so neither its identity nor the
	// fact that a worker held it may carry over: leaving the id in place would let
	// a redelivery of that same envelope earn a second, undeserved retry.
	t.attemptID, t.dequeued = "", false
	// Restart the ready-list clock and ask Dequeue to restart the per-tx metrics
	// window, which the finished attempt's ObserveTxComplete has consumed.
	t.readyAt = time.Now()
	t.restartMetrics = true
	q.ready = append(q.ready, t.tx)
	q.cond.Broadcast()
	metrics.Default().SetQueue(metrics.QueueTxReady, len(q.ready))
	metrics.Default().TxMVCCRetried.Inc()
	depGraphLogger.Warnf(
		"[MVCC-RETRY] tx %s conflicted and is being executed again (attempt %d of %d); "+
			"it keeps its graph node, so its dependents stay held",
		hash.Hex(), t.retries+1, q.maxMVCCRetries+1)
	return true
}

// giveUp reports that a conflicted transaction gets no further attempt,
// returning the error the caller should debug-panic on. The caller untracks it,
// which releases its node.
//
// This should be unreachable at any budget: the conflict is the problem, not the
// number of attempts spent on it, and neither cause below is fixed by retrying.
// A budget of zero makes us blind to them rather than immune, so even that lands
// here as a diagnosis rather than a configured outcome.
//
// Either a writer the graph cannot see is reaching these keys — a second gateway
// on the namespace, or a test writing state directly, both breaking the
// single-gateway assumption — or the keys moved under us. The graph holds the
// *first* execution's keys and a retry re-executes, so a contract branching on
// state can touch a key the first execution did not, which is then neither
// protected nor recorded (the assumption ReusableEndorsement documents) and a
// transaction from this very queue can conflict with the retry. The message
// names both, since nothing here can tell which.
//
// Releasing the node makes things worse rather than containing them: the
// dependents go out to face whatever refused this transaction and may fail the
// same way. Holding it would strand them for good, so there is no good option
// here — only a loud one.
//
// Caller must hold q.mu.
func (q *DepGraphQueue) giveUp(o txOutcome, blockNum uint64) error {
	metrics.Default().TxMVCCRetriesExhausted.Inc()

	var nonce uint64
	if t := q.tracked[o.hash]; t != nil && t.tx != nil {
		nonce = t.tx.Nonce()
	}

	err := fmt.Errorf(
		"[MVCC-GIVEUP] tx %s dropped after %d write-conflict attempts: from=%s nonce=%d block=%d\n"+
			"  None of its writes were applied, so it has no receipt and eth_getTransactionByHash "+
			"now answers null for it.\n"+
			"  Its nonce was not consumed, so this sender's later transactions stay parked until "+
			"nonce %d is resubmitted, and are dropped %s after they were parked.\n"+
			"  Likely causes: (1) a writer outside this gateway is writing these keys — a second "+
			"gateway on the namespace, or a test writing state directly; (2) re-executing this "+
			"transaction touched keys its first execution did not, which the dependency graph does "+
			"not protect, so another transaction from this same gateway conflicted with it.\n"+
			"  Action: the client must resubmit nonce %d. Check that only this gateway submits to "+
			"the namespace, and whether this contract varies the keys it touches depending on state",
		o.hash.Hex(), q.maxMVCCRetries+1, o.from.Hex(), nonce, blockNum,
		nonce, defaultParkedTTL, nonce)
	depGraphLogger.Error(err)
	return err
}

// reportUntrackedConflict records an MVCC conflict that arrived for a
// transaction this queue has no entry for. It schedules nothing: the caller
// untracks the hash, which is a no-op, and the transaction is final.
//
// What the client sees is the Ethereum answer for a transaction that never
// reached a block: no row is stored for an MVCC conflict, nothing tracks
// the hash, so eth_getTransactionByHash and eth_getTransactionReceipt both
// answer null. The nonce was never consumed, so resubmitting it is the recovery,
// and it is the same resubmission the client would make against a node that
// dropped the transaction from its pool.
//
// It logs and returns nothing, unlike giveUp, which hands back an error Handle
// debug-panics on. The two look like siblings and are not. Both of giveUp's
// causes are invariant violations, which is why its own doc holds it unreachable
// at any budget. Of the causes here, only an outside writer is; the others are
// ordinary operation. A transaction in flight when the process restarts is
// submitted by one process and answered to the next, which has no entry for it.
// An ambiguous submit failure has Complete drop the entry (see BatchSubmitter)
// while the envelope may already be at the orderer. Neither is a bug, and
// nothing here can tell them from the one that is. DebugPanic is for a state
// that cannot arise; this one arises on an ordinary restart, so it would stop
// the gateway on normal behaviour.
//
// The live flag therefore only picks the level, the way logRejected's does in
// Chain. Before the queue is live these blocks predate the process, so nothing
// was lost and there is nobody to tell; that window is not a corner case,
// either, because a gateway whose block store is empty resumes at block 0 (see
// storage.Store.Init), so a fresh deployment, a lost volume or a wiped database
// replays the entire ledger through Handle, every historical conflict included.
//
// What it is not is silent: a transaction the gateway accepted is gone, and the
// line says so and names the resubmission that recovers it.
//
// Caller must hold q.mu.
func (q *DepGraphQueue) reportUntrackedConflict(o txOutcome, blockNum uint64) {
	if !q.live.Load() {
		// Catch-up. Every transaction in these blocks predates this process, so
		// there is no lost entry to report and no action for a client: the nonce
		// advice below would name a nonce that was consumed long ago.
		depGraphLogger.Debugf(
			"DepGraphQueue.reportUntrackedConflict() tx %s conflicted in block %d, seen while "+
				"catching up, so it is not this process's to retry", o.hash.Hex(), blockNum)
		return
	}

	metrics.Default().TxMVCCUntracked.Inc()
	metrics.Default().ForgetTx(o.hash)

	nonce := "unknown"
	if o.tx != nil {
		nonce = strconv.FormatUint(o.tx.Nonce(), 10)
	}
	depGraphLogger.Warnf(
		"[MVCC-UNTRACKED] tx %s conflicted in block %d but this queue has no entry for it, so "+
			"there is nothing to retry from and it is final: from=%s nonce=%s\n"+
			"  It applied no state and consumed no nonce, so it has no receipt and "+
			"eth_getTransactionByHash answers null for it.\n"+
			"  Action: the client must resubmit nonce %s, which is still its next one; this "+
			"sender's later transactions stay parked behind that gap and are dropped %s after "+
			"they were parked.\n"+
			"  Likely causes, commonest first: (1) this gateway restarted while the transaction "+
			"was in flight, so the process that submitted it is not the one being told about it; "+
			"(2) the entry was dropped while the transaction was in flight anyway, for which "+
			"Complete after an ambiguous submit failure is the known route; (3) a writer outside "+
			"this gateway is submitting to the namespace, breaking the single-gateway assumption "+
			"the dependency graph relies on -- the only one of the three that is a fault",
		o.hash.Hex(), blockNum, o.from.Hex(), nonce, nonce, defaultParkedTTL)
}

// reuseWindow is how many blocks an endorsement can be reused across. One that
// waited longer is re-executed: it has most likely gone stale anyway, and the
// bound keeps lastWrite to the writes of the last reuseWindow blocks.
const reuseWindow = 64

// keepEndorsement records what tx read and wrote and keeps its endorsement for
// processTx. seq is the commitSeq it was executed at.
//
// This assumes the endorser's state already includes every block Handle has
// counted, which holds for the local endorser, whose store handles blocks before
// the gateway does. A lagging remote endorser could serve an older read; the
// second execution this replaces, made later, had a similar exposure.
func (q *DepGraphQueue) keepEndorsement(hash common.Hash, seq uint64, end sdk.Endorsement, content *applicationpb.Tx) {
	reads, writes := readWriteKeys(content)
	q.mu.Lock()
	defer q.mu.Unlock()
	if t, ok := q.tracked[hash]; ok {
		t.end, t.endorsed, t.readSeq, t.reads, t.writes = end, true, seq, reads, writes
	}
}

// recordCommitted counts one block and notes the keys its valid tracked
// transactions wrote, dropping those of the block that falls out of the reuse
// window. It must run before settle, which forgets their write sets. Caller
// must hold q.mu.
//
// Only transactions this queue still tracks are seen: a domain.Block carries no
// read-write sets, so a write by another gateway, or by a tx already completed
// after an ambiguous submit failure, goes unnoticed, and so does state the test
// RPCs change directly (hardhat_set*, evm_revert). A reused endorsement that
// read it then fails the committer's MVCC check instead of being re-executed.
func (q *DepGraphQueue) recordCommitted(txs []domain.Transaction) {
	seq := q.commitSeq.Add(1)
	slot := &q.recent[seq%reuseWindow]
	for _, k := range *slot {
		if q.lastWrite[k] == seq-reuseWindow {
			delete(q.lastWrite, k)
		}
	}
	clear(*slot)
	*slot = (*slot)[:0]

	for _, tx := range txs {
		if !tx.FabricTxStatus.Valid() {
			continue
		}
		t, ok := q.tracked[common.BytesToHash(tx.TxHash)]
		if !ok {
			continue
		}
		for _, k := range t.writes {
			q.lastWrite[k] = seq
			*slot = append(*slot, k)
		}
	}
}

// ReusableEndorsement hands over, once, the endorsement submitToManager made
// for hash, if nothing it read has been overwritten since. Call it after Dequeue
// serves hash: by then every transaction it depended on has finished, and none
// depending on it can commit first, so only commits seen so far can stale it.
//
// When it reports false, the caller executes again, as before this existed.
// The graph and recordCommitted still hold the first execution's read-write
// set, so this relies on a re-execution touching the same keys: a key only the
// re-execution touches is neither protected from new transactions nor recorded.
func (q *DepGraphQueue) ReusableEndorsement(hash common.Hash) (sdk.Endorsement, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	t, ok := q.tracked[hash]
	if !ok || !t.endorsed {
		return sdk.Endorsement{}, false
	}
	end := t.end
	t.end, t.endorsed = sdk.Endorsement{}, false
	if q.commitSeq.Load()-t.readSeq >= reuseWindow {
		return sdk.Endorsement{}, false
	}
	for _, k := range t.reads {
		if q.lastWrite[k] > t.readSeq {
			return sdk.Endorsement{}, false
		}
	}
	return end, true
}

// release hands finished transactions back to the manager, which is what frees
// their dependents. This blocks rather than dropping: a node that never arrives
// strands everything behind it for good.
func (q *DepGraphQueue) release(nodes dependencygraph.TxNodeBatch) {
	if len(nodes) == 0 {
		return
	}
	select {
	case q.validated <- nodes:
	case <-q.ctx.Done():
	}
}

// drop removes a transaction that will never reach the manager.
func (q *DepGraphQueue) drop(hash common.Hash) {
	metrics.Default().ForgetTx(hash)
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.tracked[hash]; !ok {
		depGraphLogger.Warnf("DepGraphQueue.drop() tx %s not tracked", hash.Hex())
		return
	}
	delete(q.tracked, hash)
}

// Close stops the manager and wakes anyone blocked in Dequeue. Safe to call
// more than once.
func (q *DepGraphQueue) Close() { q.closeOnce() }

func (q *DepGraphQueue) shutdown() {
	depGraphLogger.Infof("DepGraphQueue shutting down")
	q.mu.Lock()
	q.done = true
	q.cond.Broadcast()
	q.mu.Unlock()

	q.cancel()
	q.wg.Wait()
	depGraphLogger.Infof("DepGraphQueue shutdown complete")
}

// Stats returns committed, invalid and enqueued counts. The conflict slot stays
// zero: the graph reports contention as a peak, which divided by the enqueued
// total would not be the rate the shared callers print. PeakDependentTxs has it.
func (q *DepGraphQueue) Stats() (int, int, int, int) {
	// TODO: pull missing stats from the dependency manager
	return q.total, q.invalid, 0, 0
}
