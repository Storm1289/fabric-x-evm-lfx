/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package core

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	ethcore "github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/eth/filters"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-x-evm/api/endorsementpb"
	co "github.com/hyperledger/fabric-x-evm/common"
	gwapi "github.com/hyperledger/fabric-x-evm/gateway/api"
	"github.com/hyperledger/fabric-x-evm/gateway/domain"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

// These two tests cover a transaction the committer REJECTED for a reason other
// than an MVCC conflict -- an invalid signature, which is also what an
// endorsement-policy failure is reported as on Fabric-X, confirmed against the
// real network in integration/under_endorsed_test.go.
//
// Before onlyApplied widened its predicate, every query RPC here reported such a
// transaction as mined with a status-0 receipt -- which in Ethereum means
// "included, executed, failed, nonce spent" -- while the nonce gate
// simultaneously held that the nonce had never been spent. The first test now
// pins the whole query surface answering nothing, and the second pins the nonce
// half, so the two halves can never drift apart again.
//
// Run with -v to see the JSON each RPC returns.

// ---- a real EthAPI over a real store ----

// rpcBackend adapts a Chain to gwapi.Backend so the production EthAPI can be
// driven over a real SQLite store. Only the read paths the query RPCs use are
// implemented; committedNonce is what committed state reports for every account,
// standing in for the endorser.
type rpcBackend struct {
	chain          *Chain
	committedNonce uint64
}

func (b *rpcBackend) ChainID(context.Context) (*big.Int, error) {
	return big.NewInt(testChainID), nil
}

func (b *rpcBackend) BlockNumber(ctx context.Context) (uint64, error) {
	return b.chain.Store.BlockNumber(ctx)
}

func (b *rpcBackend) GetBlockByNumber(ctx context.Context, num uint64, full bool) (*domain.Block, error) {
	if num == math.MaxUint64 {
		return b.chain.Store.LatestBlock(ctx, full)
	}
	return b.chain.Store.GetBlockByNumber(ctx, num, full)
}

func (b *rpcBackend) GetBlockByHash(ctx context.Context, hash common.Hash, full bool) (*domain.Block, error) {
	return b.chain.Store.GetBlockByHash(ctx, hash.Bytes(), full)
}

func (b *rpcBackend) BlockNumberByHash(ctx context.Context, hash common.Hash) (*uint64, error) {
	return b.chain.Store.BlockNumberByHash(ctx, hash.Bytes())
}

func (b *rpcBackend) GetBlockTxCountByHash(ctx context.Context, hash common.Hash) (int64, error) {
	return b.chain.Store.GetBlockTxCountByHash(ctx, hash.Bytes())
}

func (b *rpcBackend) GetBlockTxCountByNumber(ctx context.Context, num uint64) (int64, error) {
	return b.chain.Store.GetBlockTxCountByNumber(ctx, num)
}

func (b *rpcBackend) NonceAt(context.Context, common.Address, *big.Int) (uint64, error) {
	return b.committedNonce, nil
}

func (b *rpcBackend) BalanceAt(context.Context, common.Address, *big.Int) (*big.Int, error) {
	return big.NewInt(0), nil
}

func (b *rpcBackend) StorageAt(context.Context, common.Address, common.Hash, *big.Int) ([]byte, error) {
	return nil, nil
}

func (b *rpcBackend) CodeAt(context.Context, common.Address, *big.Int) ([]byte, error) {
	return nil, nil
}

func (b *rpcBackend) TransactionByHash(ctx context.Context, hash common.Hash) (*domain.Transaction, error) {
	return b.chain.Store.GetTransactionByHash(ctx, hash.Bytes())
}

func (b *rpcBackend) GetTransactionByBlockHashAndIndex(
	ctx context.Context, hash common.Hash, idx int64,
) (*domain.Transaction, error) {
	return b.chain.Store.GetTransactionByBlockHashAndIndex(ctx, hash.Bytes(), idx)
}

func (b *rpcBackend) GetTransactionByBlockNumberAndIndex(
	ctx context.Context, num uint64, idx int64,
) (*domain.Transaction, error) {
	return b.chain.Store.GetTransactionByBlockNumberAndIndex(ctx, num, idx)
}

func (b *rpcBackend) GetLogs(ctx context.Context, q domain.LogFilter) ([]domain.Log, error) {
	return b.chain.Store.GetLogs(ctx, q)
}

// Write paths: unreachable from a query, so a call is a test bug rather than a
// case to handle.
func (b *rpcBackend) SendTransaction(context.Context, *types.Transaction) error {
	panic("rpcBackend: SendTransaction is not part of the query surface")
}

func (b *rpcBackend) CallContract(context.Context, ethereum.CallMsg, *big.Int) ([]byte, error) {
	panic("rpcBackend: CallContract is not part of the query surface")
}

func (b *rpcBackend) EstimateGas(context.Context, ethereum.CallMsg, *big.Int) (uint64, error) {
	panic("rpcBackend: EstimateGas is not part of the query surface")
}

// ---- the ledger under test ----

const (
	nonceCommitted = 0 // committed, EVM success
	nonceReverted  = 1 // committed, EVM revert: status 0 and the nonce IS spent
	nonceRejected  = 2 // REJECTED for an invalid signature: status 0 and the nonce is NOT spent
)

// ---- the tests ----

// No query RPC reports a rejected transaction at all, while a genuine EVM revert
// in the same block keeps its status-0 receipt — which is the distinction the
// whole fix turns on, since only one of the two spent its nonce.
func TestRejectedTx_QueryRPCsReportNothing(t *testing.T) {
	ctx := context.Background()
	key := newKey(t)
	from := senderAddr(key)

	type entry struct {
		nonce  uint64
		status blocks.Status
		exec   endorsementpb.ExecutionStatus
	}
	entries := []entry{
		{nonceCommitted, blocks.StatusCommitted, endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS},
		{nonceReverted, blocks.StatusCommitted, endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED},
		// The committer refused this one. It applied no state and spent no nonce.
		{nonceRejected, blocks.StatusInvalidSignature, endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS},
	}

	blockHash := common.HexToHash("0xb10c")
	hashes := make([]common.Hash, len(entries))
	btxs := make([]blocks.Transaction, len(entries))
	for i, e := range entries {
		tx := newValidTx(t, key, validTxOpts{nonce: e.nonce})
		raw, err := tx.MarshalBinary()
		require.NoError(t, err)
		hashes[i] = tx.Hash()
		btxs[i] = blocks.Transaction{
			ID:        tx.Hash().Hex(),
			Number:    int64(i),
			Status:    e.status,
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{raw},
			Payload:   execPayload(t, e.exec, 21000),
		}
	}

	chain, err := NewChain(filepath.Join(t.TempDir(), "gateway.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = chain.Close() })
	require.NoError(t, chain.Handle(ctx, blocks.Block{
		Number:       1,
		Hash:         blockHash.Bytes(),
		Transactions: btxs,
	}))

	// Committed state: nonces 0 and 1 were applied, so the sender's next nonce is
	// 2 -- the very nonce whose receipt claims to have been spent.
	api := gwapi.NewEthAPI(&rpcBackend{chain: chain, committedNonce: nonceRejected})
	// show logs what the RPC actually returns on the wire, and returns it so a
	// test can assert against the marshalled form -- which is the only way to
	// reach a transaction's hash through RPCTransaction, whose tx field is
	// unexported.
	show := func(what string, v any, err error) string {
		t.Helper()
		require.NoError(t, err, what)
		b, mErr := json.Marshal(v)
		require.NoError(t, mErr, what)
		t.Logf("%-46s %s", what, b)
		return string(b)
	}

	// eth_getTransactionByHash: nothing. The same answer go-ethereum gives for a
	// transaction that never reached a block.
	rejectedTx, err := api.GetTransactionByHash(ctx, hashes[2])
	show("eth_getTransactionByHash(rejected)", rejectedTx, err)
	assert.Nil(t, rejectedTx, "a rejected transaction must not be served as if it were mined")

	// eth_getTransactionReceipt: nothing, so no status can be misread as
	// "nonce spent".
	rejectedRcpt, err := api.GetTransactionReceipt(ctx, hashes[2])
	show("eth_getTransactionReceipt(rejected)", rejectedRcpt, err)
	assert.Nil(t, rejectedRcpt)

	// The genuine revert keeps its status-0 receipt: it really did run and really
	// did spend its nonce, so that receipt is honest and must survive the fix.
	revertedRcpt, err := api.GetTransactionReceipt(ctx, hashes[1])
	show("eth_getTransactionReceipt(reverted)", revertedRcpt, err)
	require.NotNil(t, revertedRcpt, "a revert is a committed outcome and keeps its receipt")
	assert.Equal(t, uint64(0), revertedRcpt.Status)

	// And the successful one is untouched.
	committedRcpt, err := api.GetTransactionReceipt(ctx, hashes[0])
	show("eth_getTransactionReceipt(committed)", committedRcpt, err)
	require.NotNil(t, committedRcpt)
	assert.Equal(t, uint64(1), committedRcpt.Status)

	// eth_getTransactionByBlockNumberAndIndex and ...ByBlockHashAndIndex: index 2
	// no longer exists. The kept rows keep their ledger indices, so the sequence
	// is sparse rather than renumbered.
	byNumIdx, err := api.GetTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(1), hexutil.Uint(2))
	show("eth_getTransactionByBlockNumberAndIndex(1,2)", byNumIdx, err)
	assert.Nil(t, byNumIdx)

	byHashIdx, err := api.GetTransactionByBlockHashAndIndex(ctx, blockHash, hexutil.Uint(2))
	show("eth_getTransactionByBlockHashAndIndex(bh,2)", byHashIdx, err)
	assert.Nil(t, byHashIdx)

	// eth_getBlockTransactionCountBy*: two, matching what the ledger applied.
	countByNum, err := api.GetBlockTransactionCountByNumber(ctx, rpc.BlockNumber(1))
	show("eth_getBlockTransactionCountByNumber(1)", countByNum, err)
	require.NotNil(t, countByNum)
	assert.Equal(t, hexutil.Uint(2), *countByNum)

	countByHash, err := api.GetBlockTransactionCountByHash(ctx, blockHash)
	show("eth_getBlockTransactionCountByHash(bh)", countByHash, err)
	require.NotNil(t, countByHash)
	assert.Equal(t, hexutil.Uint(2), *countByHash)

	// eth_getBlockByNumber with full transactions: the rejected one is absent.
	blk, err := api.GetBlockByNumber(ctx, rpc.BlockNumber(1), true)
	blkJSON := show("eth_getBlockByNumber(1, full)", blk, err)
	require.NotNil(t, blk)
	assert.NotContains(t, blkJSON, hashes[2].Hex(), "the rejected transaction must not appear in the block")

	// eth_getBlockReceipts: two receipts for the two transactions that applied.
	rcpts, err := api.GetBlockReceipts(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(1)))
	show("eth_getBlockReceipts(1)", rcpts, err)
	assert.Len(t, rcpts, 2)

	// eth_getLogs: unchanged, since a rejected transaction emitted nothing.
	logs, err := api.GetLogs(ctx, filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)})
	show("eth_getLogs(block 1)", logs, err)
	assert.Empty(t, logs)

	// eth_getTransactionCount: still 2, and now nothing contradicts it. The
	// rejected transaction's nonce is the sender's next, and no receipt claims
	// otherwise.
	pendingCount, err := api.GetTransactionCount(ctx, from, rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber))
	show("eth_getTransactionCount(from, pending)", pendingCount, err)
	require.NotNil(t, pendingCount)
	assert.Equal(t, hexutil.Uint64(nonceRejected), *pendingCount,
		"the rejected transaction's nonce is still the sender's next one")
}

// The nonce half of the contract, which is what makes answering null correct
// rather than merely convenient: a rejected transaction leaves its nonce
// available, and the gate is the gateway's own record of that. Nothing may now
// contradict it -- with no row stored, no receipt claims the nonce was spent --
// so this pins the gate's side and the query RPCs above pin the other, and the
// two cannot drift apart again.
func TestRejectedTx_NonceIsNotConsumed(t *testing.T) {
	ctx := context.Background()
	key := newKey(t)

	build := func(nonce uint64, status blocks.Status) blocks.Transaction {
		t.Helper()
		tx := newValidTx(t, key, validTxOpts{nonce: nonce})
		raw, err := tx.MarshalBinary()
		require.NoError(t, err)
		return blocks.Transaction{
			ID:        tx.Hash().Hex(),
			Number:    int64(nonce),
			Status:    status,
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{raw},
			Payload:   succeededPayload(t),
		}
	}

	// The same block as the RPC test: 0 and 1 applied, 2 rejected.
	domainBlock, err := ConvertToDomain(blocks.Block{
		Number: 1,
		Hash:   common.HexToHash("0xb10c").Bytes(),
		Transactions: []blocks.Transaction{
			build(nonceCommitted, blocks.StatusCommitted),
			build(nonceReverted, blocks.StatusCommitted),
			build(nonceRejected, blocks.StatusInvalidSignature),
		},
	})
	require.NoError(t, err)

	gate, q := newTestGate(newStubState())
	gate.Observe(domainBlock.Transactions)

	// The rejected nonce is still the sender's next, so the resubmission a null
	// answer invites is admitted straight through -- the recovery works.
	require.NoError(t, gate.Admit(ctx, newValidTx(t, key, validTxOpts{nonce: nonceRejected})))
	assert.Equal(t, []uint64{nonceRejected}, q.nonces(),
		"the gate still expects the nonce the rejected transaction did not spend")

	// Whereas the reverted transaction really did spend its nonce, so resubmitting
	// that one is refused. That is the distinction a status-0 receipt cannot draw,
	// since it means "ran and failed" for both, and the reason a rejection must not
	// be given one.
	err = gate.Admit(ctx, newValidTx(t, key, validTxOpts{nonce: nonceReverted}))
	require.ErrorIs(t, err, ethcore.ErrNonceTooLow)

	// And what a receipt would have cost: a client sent on to the next nonce parks
	// behind a gap that nothing will fill. Still worth pinning, because it is the
	// damage the dropped row avoids rather than anything the gateway now reports.
	require.NoError(t, gate.Admit(ctx, newValidTx(t, key, validTxOpts{nonce: nonceRejected + 1})))
	assert.Equal(t, []uint64{nonceRejected}, q.nonces(),
		"the follow-on transaction is parked, not enqueued, and the reaper drops it after "+
			defaultParkedTTL.String())
}

// ---- how a rejection is reported ----

// capturedLog is one line logRejected produced, as the observer saw it. The
// level is captured because it is half the message: it is what tells an operator
// whether the line calls for action.
type capturedLog struct {
	level zapcore.Level
	msg   string
}

// observeCoreLogs captures everything gateway.core logs for the duration of the
// test, at Debug and above. Both parts are needed: SetObserver sees an entry only
// if the global level enabler already admits it, so without ActivateSpec a Debug
// line is dropped before any observer runs -- and a Debug line is exactly what
// one of the cases below asserts.
func observeCoreLogs(t *testing.T) *capturedLogs {
	t.Helper()
	spec := flogging.LoggerLevel("gateway.core")
	flogging.ActivateSpec("gateway.core=debug")
	var got capturedLogs
	flogging.SetObserver(logObserver{&got})
	t.Cleanup(func() {
		flogging.SetObserver(nil)
		flogging.ActivateSpec("gateway.core=" + spec)
	})
	return &got
}

// capturedLogs is every line one test captured, in order.
type capturedLogs []capturedLog

type logObserver struct{ into *capturedLogs }

func (o logObserver) Check(e zapcore.Entry, _ *zapcore.CheckedEntry) {
	*o.into = append(*o.into, capturedLog{level: e.Level, msg: e.Message})
}
func (logObserver) WriteEntry(zapcore.Entry, []zapcore.Field) {}

// find returns the single captured line containing tag, failing if there is not
// exactly one: two would mean a rejection was reported twice, and none that the
// case this test is about took a different branch than it claims.
func (o *capturedLogs) find(t *testing.T, tag string) capturedLog {
	t.Helper()
	var hits []capturedLog
	for _, l := range *o {
		if strings.Contains(l.msg, tag) {
			hits = append(hits, l)
		}
	}
	require.Len(t, hits, 1, "expected exactly one %s line, captured: %v", tag, *o)
	return hits[0]
}

// The level and the tag are the contract, not decoration. An MVCC conflict is a
// routine cost of execute-order-commit that the gateway itself resolves, so it
// must not be reported with the tag and level reserved for a verdict a client has
// to act on -- and under load there are a lot of them, so an Error line for each
// would bury the rejections that do need acting on.
func TestLogRejected_ConflictAndFinalRejectionDiffer(t *testing.T) {
	key := newKey(t)
	build := func(nonce uint64, status blocks.Status) domain.Transaction {
		t.Helper()
		tx := newValidTx(t, key, validTxOpts{nonce: nonce})
		raw, err := tx.MarshalBinary()
		require.NoError(t, err)
		btx := blocks.Transaction{
			// Deliberately unrelated to the Ethereum hash. The real Fabric id is
			// ComputeTxID(nonce, creator) over a random nonce drawn per endorsement,
			// so reusing the hash here would make the log lines read as though the
			// two were the same identifier -- and the duplicate case below turns on
			// their being different.
			ID:        fmt.Sprintf("fabric-tx-%02d", nonce),
			Number:    int64(nonce),
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{raw},
			Payload:   succeededPayload(t),
		}
		btx.SetStatus(status, int32(status), status.String())
		ebl, err := ConvertToDomain(blocks.Block{
			Number: 7, Hash: common.HexToHash("0xb10c").Bytes(),
			Transactions: []blocks.Transaction{btx},
		})
		require.NoError(t, err)
		return ebl.Transactions[0]
	}

	t.Run("live", func(t *testing.T) {
		logs := observeCoreLogs(t)
		kept := onlyApplied([]domain.Transaction{
			build(0, blocks.StatusCommitted),
			build(1, blocks.StatusMVCCConflict),
			build(2, blocks.StatusInvalidSignature),
		}, 7, true)
		require.Len(t, kept, 1, "only the applied transaction is kept")

		// The conflict: a warning, and no instruction to the sender, because the
		// gateway is about to execute it again.
		conflict := logs.find(t, "[CONFLICT]")
		assert.Equal(t, zapcore.WarnLevel, conflict.level)
		assert.NotContains(t, conflict.msg, "must resubmit",
			"the retry is the gateway's; telling the sender to resubmit would have it race that retry")

		// The final rejection: an error, with the one recovery available.
		rejected := logs.find(t, "[REJECTED]")
		assert.Equal(t, zapcore.ErrorLevel, rejected.level)
		assert.Contains(t, rejected.msg, "must resubmit nonce 2")
	})

	// A duplicate's own status describes the second submission, not the
	// transaction: the first instance's verdict is the one that stands, and since
	// the committer records a status for every outcome but this one, that verdict
	// may equally be a commit or an abort. So the line must not claim the nonce is
	// free or that the hash answers null -- if the first instance committed, the
	// nonce is spent and a receipt is stored under this very hash.
	t.Run("duplicate names the first instance, not this one", func(t *testing.T) {
		logs := observeCoreLogs(t)
		onlyApplied([]domain.Transaction{build(3, blocks.StatusDuplicateTxID)}, 7, true)

		dup := logs.find(t, "[REJECTED-DUPLICATE]")
		assert.Equal(t, zapcore.ErrorLevel, dup.level)
		assert.NotContains(t, dup.msg, "must resubmit nonce",
			"whether nonce 3 is free depends on the first instance, so this line must not prescribe")
		assert.NotContains(t, dup.msg, "consumed no nonce",
			"the first instance may well have consumed it")

		// And it is not also reported as a plain rejection: one transaction, one line.
		for _, l := range *logs {
			assert.NotContains(t, l.msg, "[REJECTED] ")
		}
	})

	t.Run("replaying history", func(t *testing.T) {
		logs := observeCoreLogs(t)
		onlyApplied([]domain.Transaction{
			build(1, blocks.StatusMVCCConflict),
			build(2, blocks.StatusInvalidSignature),
		}, 7, false)

		// Still recorded, since a rejection in history is worth tracing, but not at
		// a level that asks anyone to act: the sender is long gone.
		assert.Equal(t, zapcore.DebugLevel, logs.find(t, "[CONFLICT]").level)
		assert.Equal(t, zapcore.DebugLevel, logs.find(t, "[REJECTED]").level)
	})
}
