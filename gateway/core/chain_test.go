/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package core

import (
	"context"
	"crypto/ecdsa"
	"math/big"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/hyperledger/fabric-x-evm/api/endorsementpb"
	co "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- helpers ---

func createTestEthTx(t *testing.T, key *ecdsa.PrivateKey, to common.Address, value *big.Int) *types.Transaction {
	t.Helper()
	tx := types.NewTransaction(0, to, value, 21000, big.NewInt(1000), []byte("test data"))
	signer := types.NewEIP155Signer(big.NewInt(4011))
	signed, err := types.SignTx(tx, signer, key)
	require.NoError(t, err)
	return signed
}

func marshaledEthTx(t *testing.T, key *ecdsa.PrivateKey, to common.Address, value *big.Int) []byte {
	t.Helper()
	b, err := createTestEthTx(t, key, to, value).MarshalBinary()
	require.NoError(t, err)
	return b
}

func execPayload(t *testing.T, status endorsementpb.ExecutionStatus, gasUsed uint64) []byte {
	t.Helper()
	b, err := co.MarshalBatchExecutionMetadata([]*endorsementpb.ExecutionMetadata{{Status: status, GasUsed: gasUsed}})
	require.NoError(t, err)
	return b
}

func succeededPayload(t *testing.T) []byte {
	return execPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000)
}

// --- convertToDomain ---

func TestConvertToDomain_ValidTx(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	ethb := marshaledEthTx(t, key, common.HexToAddress("0x1111111111111111111111111111111111111111"), big.NewInt(100))

	b := blocks.Block{
		Number:     42,
		Hash:       []byte("block-hash"),
		ParentHash: []byte("parent-hash"),
		Timestamp:  12345,
		Transactions: []blocks.Transaction{{
			ID:        "tx-1",
			Number:    0,
			Status:    blocks.StatusCommitted,
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{ethb},
			Payload:   succeededPayload(t),
		}},
	}

	got, err := ConvertToDomain(b)
	require.NoError(t, err)

	assert.Equal(t, uint64(42), got.BlockNumber)
	assert.Equal(t, []byte("block-hash"), got.BlockHash)
	assert.Equal(t, []byte("parent-hash"), got.ParentHash)
	assert.Equal(t, int64(12345), got.Timestamp)
	require.Len(t, got.Transactions, 1)
	assert.Equal(t, uint8(1), got.Transactions[0].Status)
	assert.Equal(t, "tx-1", got.Transactions[0].FabricTxID)
	assert.Equal(t, blocks.StatusCommitted, got.Transactions[0].FabricTxStatus)
}

func TestConvertToDomain_InvalidTxStatus(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	ethb := marshaledEthTx(t, key, common.HexToAddress("0x1111111111111111111111111111111111111111"), big.NewInt(100))

	b := blocks.Block{
		Number: 1,
		Transactions: []blocks.Transaction{{
			ID:        "tx-bad",
			Status:    blocks.StatusMVCCConflict, // invalid tx
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{ethb},
			Payload:   succeededPayload(t),
		}},
	}

	got, err := ConvertToDomain(b)
	require.NoError(t, err)

	require.Len(t, got.Transactions, 1)
	assert.Equal(t, uint8(0), got.Transactions[0].Status)
	assert.Equal(t, blocks.StatusMVCCConflict, got.Transactions[0].FabricTxStatus)
}

// A Fabric-invalid tx can still carry events recorded during endorsement-time
// simulation, before the later conflict was detected. Since those effects
// were never committed, their logs must not be surfaced either. Examples: MVCC
// conflict or endorsement policy error. Same for an invalid ethereum transaction.
func TestConvertToDomain_InvalidTxDropsLogs(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	to := common.HexToAddress("0x1111111111111111111111111111111111111111")
	ethb := marshaledEthTx(t, key, to, big.NewInt(100))

	events := resilienceEvents(t, "tx-bad", []co.Log{{
		Address: to.Bytes(),
		Topics:  [][]byte{resilienceHash(0xAA)},
		Data:    []byte{0x01},
	}})

	b := blocks.Block{
		Number: 1,
		Transactions: []blocks.Transaction{{
			ID:        "tx-bad",
			Status:    blocks.StatusMVCCConflict, // invalid tx, but events survive from simulation
			Event:     events,
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{ethb},
			Payload:   succeededPayload(t),
		}},
	}

	got, err := ConvertToDomain(b)
	require.NoError(t, err)

	require.Len(t, got.Transactions, 1)
	assert.Equal(t, uint8(0), got.Transactions[0].Status)
	assert.Empty(t, got.Transactions[0].Logs)
}

func TestConvertToDomain_SkipsNonEVMTx(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	ethb := marshaledEthTx(t, key, common.HexToAddress("0x1111111111111111111111111111111111111111"), big.NewInt(100))

	b := blocks.Block{
		Number: 1,
		Transactions: []blocks.Transaction{
			{ID: "tx-no-args", Status: blocks.StatusCommitted, EventName: co.ProposalTypeEVMTx, InputArgs: nil},
			{ID: "tx-no-marker", Status: blocks.StatusCommitted, InputArgs: [][]byte{ethb}},
			{ID: "tx-other-event", Status: blocks.StatusCommitted, EventName: "event", InputArgs: [][]byte{ethb}},
		},
	}

	got, err := ConvertToDomain(b)
	require.NoError(t, err)

	assert.Len(t, got.Transactions, 0)
}

// Each Ethereum tx of a batch becomes its own row, in order, sharing the Fabric-X tx id;
// gas and log indexes run across the batch.
func TestConvertToDomain_Batch(t *testing.T) {
	to := common.HexToAddress("0x1111111111111111111111111111111111111111")
	var raws [][]byte
	for range 2 {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		raws = append(raws, marshaledEthTx(t, key, to, big.NewInt(1)))
	}
	payload, err := co.MarshalBatchExecutionMetadata([]*endorsementpb.ExecutionMetadata{
		{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, GasUsed: 21000},
		{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, GasUsed: 30000},
	})
	require.NoError(t, err)
	event, err := co.MarshalBatchLogs([][]co.Log{{{Address: to.Bytes()}}, {{Address: to.Bytes()}, {Address: to.Bytes()}}})
	require.NoError(t, err)

	got, err := ConvertToDomain(blocks.Block{Number: 1, Transactions: []blocks.Transaction{{
		ID: "batch", Status: blocks.StatusCommitted, EventName: co.ProposalTypeEVMTx,
		InputArgs: raws, Payload: payload, Event: event,
	}}})
	require.NoError(t, err)

	require.Len(t, got.Transactions, 2)
	for i, want := range []struct {
		gas, cumulative uint64
		logIndexes      []int64
	}{{21000, 21000, []int64{0}}, {30000, 51000, []int64{1, 2}}} {
		etx := got.Transactions[i]
		assert.Equal(t, raws[i], etx.RawTx, "tx %d raw", i)
		assert.Equal(t, "batch", etx.FabricTxID, "tx %d fabric id", i)
		assert.Equal(t, uint8(1), etx.Status, "tx %d status", i)
		assert.Equal(t, want.gas, etx.GasUsed, "tx %d gas", i)
		assert.Equal(t, want.cumulative, etx.CumulativeGasUsed, "tx %d cumulative gas", i)
		require.Len(t, etx.Logs, len(want.logIndexes), "tx %d logs", i)
		for j, idx := range want.logIndexes {
			assert.Equal(t, idx, etx.Logs[j].LogIndex, "tx %d log %d index", i, j)
			assert.Equal(t, etx.TxHash, etx.Logs[j].TxHash, "tx %d log %d hash", i, j)
		}
	}
	assert.Equal(t, uint64(51000), got.GasUsed, "block gas")
}

// Status and gas come from the Payload; cumulative gas adds up in block order.
func TestConvertToDomain_StatusAndGasFromPayload(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	to := common.HexToAddress("0x1111111111111111111111111111111111111111")
	tx := func(id string, nonce uint64, status blocks.Status, payload []byte) blocks.Transaction {
		signed, err := types.SignTx(types.NewTransaction(nonce, to, big.NewInt(1), 21000, big.NewInt(0), nil), types.HomesteadSigner{}, key)
		require.NoError(t, err)
		raw, err := signed.MarshalBinary()
		require.NoError(t, err)
		return blocks.Transaction{ID: id, Status: status, EventName: co.ProposalTypeEVMTx, InputArgs: [][]byte{raw}, Payload: payload}
	}

	b := blocks.Block{
		Number: 1,
		Transactions: []blocks.Transaction{
			tx("ok", 0, blocks.StatusCommitted, execPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000)),
			tx("revert", 1, blocks.StatusCommitted, execPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED, 30000)),
			tx("execfail", 2, blocks.StatusCommitted, execPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_EXEC_FAILED, 50000)),
			tx("mvcc", 3, blocks.StatusMVCCConflict, execPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 40000)),
			tx("no-payload", 4, blocks.StatusCommitted, nil),
			tx("bad-payload", 5, blocks.StatusCommitted, []byte{0xff, 0xff}),
		},
	}

	got, err := ConvertToDomain(b)
	require.NoError(t, err)

	require.Len(t, got.Transactions, 6)
	want := []struct {
		status          uint8
		gas, cumulative uint64
	}{
		{1, 21000, 21000},
		{0, 30000, 51000},
		{0, 50000, 101000},
		{0, 0, 101000}, // never ran on-chain
		{0, 0, 101000},
		{0, 0, 101000},
	}
	for i, w := range want {
		etx := got.Transactions[i]
		assert.Equal(t, w.status, etx.Status, "%s status", etx.FabricTxID)
		assert.Equal(t, w.gas, etx.GasUsed, "%s gas", etx.FabricTxID)
		assert.Equal(t, w.cumulative, etx.CumulativeGasUsed, "%s cumulative gas", etx.FabricTxID)
	}
	assert.Equal(t, uint64(101000), got.GasUsed, "block gas")
}

func TestConvertToDomain_SkipsInvalidEthBytes(t *testing.T) {
	// No EventName marker, so EVMTx skips before convertTransaction runs.
	b := blocks.Block{
		Number: 1,
		Transactions: []blocks.Transaction{{
			ID:        "tx-bad-bytes",
			Status:    blocks.StatusCommitted,
			InputArgs: [][]byte{[]byte("not-an-eth-tx")},
		}},
	}

	got, err := ConvertToDomain(b)
	require.NoError(t, err)

	assert.Len(t, got.Transactions, 0)
}

func TestConvertToDomain_InvalidEthPayloadReturnsError(t *testing.T) {
	// Marked as an EVM tx with garbage eth bytes used to panic; it must return an error.
	b := blocks.Block{
		Number: 7,
		Transactions: []blocks.Transaction{{
			ID:        "tx-corrupt",
			Status:    blocks.StatusCommitted,
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{[]byte("not-an-eth-tx")},
		}},
	}

	got, err := ConvertToDomain(b)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "tx-corrupt")
	assert.Contains(t, err.Error(), "block 7")
	assert.Empty(t, got.Transactions)
}

// Call sites follow the #407 pattern: log, DebugPanic, then return the error.
func TestChain_Handle_InvalidEthPayloadUsesDebugPanic(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "gateway.db")
	chain, err := NewChain(dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chain.Close() })

	b := blocks.Block{
		Number: 7,
		Hash:   []byte{0x07},
		Transactions: []blocks.Transaction{{
			ID:        "tx-corrupt",
			Status:    blocks.StatusCommitted,
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{[]byte("not-an-eth-tx")},
		}},
	}

	if co.DebugBuild {
		require.Panics(t, func() { _ = chain.Handle(context.Background(), b) })
		return
	}
	require.Error(t, chain.Handle(context.Background(), b))
}

func TestConvertToDomain_EmptyBlock(t *testing.T) {
	b := blocks.Block{Number: 5}
	got, err := ConvertToDomain(b)
	require.NoError(t, err)

	assert.Equal(t, uint64(5), got.BlockNumber)
	assert.Len(t, got.Transactions, 0)
}

// --- convertTransaction ---

func TestConvertTransaction_RegularTransfer(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	ethTx := createTestEthTx(t, key, to, big.NewInt(100))
	ethb, _ := ethTx.MarshalBinary()

	logIndex := int64(0)
	domainTx, err := convertTransaction(ethb, []byte("block-hash"), 42, 5, "fabric-tx-123", 1, blocks.StatusCommitted, nil, &logIndex)

	require.NoError(t, err)
	assert.Equal(t, ethTx.Hash().Bytes(), domainTx.TxHash)
	assert.Equal(t, []byte("block-hash"), domainTx.BlockHash)
	assert.Equal(t, uint64(42), domainTx.BlockNumber)
	assert.Equal(t, int64(5), domainTx.TxIndex)
	assert.Equal(t, to.Bytes(), domainTx.ToAddress)
	assert.Nil(t, domainTx.ContractAddress)
	assert.Equal(t, "fabric-tx-123", domainTx.FabricTxID)
	assert.Equal(t, uint8(1), domainTx.Status)
	assert.Equal(t, blocks.StatusCommitted, domainTx.FabricTxStatus)
	assert.NotNil(t, domainTx.FromAddress)
	assert.NotNil(t, domainTx.RawTx)
}

func TestConvertTransaction_ContractCreation(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	ethTx := types.NewContractCreation(0, big.NewInt(0), 1000000, big.NewInt(1000), []byte("contract code"))
	signer := types.NewEIP155Signer(big.NewInt(4011))
	signed, err := types.SignTx(ethTx, signer, key)
	require.NoError(t, err)
	ethb, _ := signed.MarshalBinary()

	logIndex := int64(0)
	domainTx, err := convertTransaction(ethb, []byte("block-hash"), 42, 3, "fabric-tx-456", 1, blocks.StatusCommitted, nil, &logIndex)

	require.NoError(t, err)
	assert.Nil(t, domainTx.ToAddress)
	assert.NotNil(t, domainTx.ContractAddress)
	from := crypto.PubkeyToAddress(key.PublicKey)
	assert.Equal(t, crypto.CreateAddress(from, signed.Nonce()).Bytes(), domainTx.ContractAddress)
}

func TestConvertTransaction_InvalidSignature(t *testing.T) {
	ethTx := types.NewTransaction(0,
		common.HexToAddress("0x1234567890123456789012345678901234567890"),
		big.NewInt(100), 21000, big.NewInt(1000), []byte("test"),
	)
	ethb, _ := ethTx.MarshalBinary()

	logIndex := int64(0)
	_, err := convertTransaction(ethb, []byte("block-hash"), 42, 1, "fabric-tx-789", 1, blocks.StatusCommitted, nil, &logIndex)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid sender")
}

func TestConvertToDomain_InvalidLogsReturnsError(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	ethb := marshaledEthTx(t, key, common.HexToAddress("0x1234567890123456789012345678901234567890"), big.NewInt(100))

	b := blocks.Block{Number: 42, Transactions: []blocks.Transaction{{
		ID:        "fabric-tx-logs",
		Status:    blocks.StatusCommitted,
		EventName: co.ProposalTypeEVMTx,
		InputArgs: [][]byte{ethb},
		Payload:   succeededPayload(t),
		Event:     []byte("not-json-logs"),
	}}}
	_, err = ConvertToDomain(b)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode logs")
}

// TestConvertTransaction_FabricStatuses checks that the commit status is carried
// through to the domain row independently of the EVM receipt status, which the two
// valid cases below distinguish: a revert commits on Fabric while reporting an EVM
// status of 0. The statuses are blocks.Status values, the SDK's protocol-neutral enum
// shared by both delivery paths, rather than ledger-specific validation codes.
func TestConvertTransaction_FabricStatuses(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	ethb := marshaledEthTx(t, key, common.HexToAddress("0x1234567890123456789012345678901234567890"), big.NewInt(100))

	tests := []struct {
		name         string
		ethStatus    uint8
		fabricStatus blocks.Status
		wantValid    bool
	}{
		{"committed", 1, blocks.StatusCommitted, true},
		// A revert is Fabric-valid even though its EVM status is 0.
		{"revert", 0, blocks.StatusCommitted, true},
		{"mvcc_conflict", 0, blocks.StatusMVCCConflict, false},
		{"endorsement_failure", 0, blocks.StatusEndorsementPolicyFailure, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logIndex := int64(0)
			domainTx, err := convertTransaction(ethb, []byte("bh"), 42, 1, "tx", tt.ethStatus, tt.fabricStatus, nil, &logIndex)
			require.NoError(t, err)
			assert.Equal(t, tt.ethStatus, domainTx.Status)
			assert.Equal(t, tt.fabricStatus, domainTx.FabricTxStatus)
			// The status is the only record of a Fabric-valid commit: no separate
			// boolean rides alongside it that could disagree.
			assert.Equal(t, tt.wantValid, domainTx.FabricTxStatus.Valid())
		})
	}
}

// An MVCC-rejected transaction gets no stored receipt: the gateway is about to
// execute it again, and a status-0 receipt would tell a client the transaction
// failed when its nonce is still ours and an attempt is still in flight.
func TestChain_Handle_MVCCConflictIsNotStored(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "gateway.db")
	chain, err := NewChain(dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chain.Close() })

	key := newKey(t)
	conflicted := marshaledEthTx(t, key, common.HexToAddress("0x1111111111111111111111111111111111111111"), big.NewInt(100))
	committed := marshaledEthTx(t, key, common.HexToAddress("0x2222222222222222222222222222222222222222"), big.NewInt(200))

	b := blocks.Block{
		Number: 1,
		Hash:   make([]byte, 32),
		Transactions: []blocks.Transaction{
			{
				ID:        "tx-conflicted",
				Number:    0,
				Status:    blocks.StatusMVCCConflict,
				EventName: co.ProposalTypeEVMTx,
				InputArgs: [][]byte{conflicted},
				Payload:   succeededPayload(t),
			},
			{
				ID:        "tx-committed",
				Number:    1,
				Status:    blocks.StatusCommitted,
				EventName: co.ProposalTypeEVMTx,
				InputArgs: [][]byte{committed},
				Payload:   succeededPayload(t),
			},
		},
	}
	require.NoError(t, chain.Handle(context.Background(), b))

	conflictedHash := ethTxHash(t, conflicted)
	got, err := chain.Store.GetTransactionByHash(context.Background(), conflictedHash.Bytes())
	require.NoError(t, err)
	require.Nil(t, got, "a transaction that will be retried must not have a receipt yet")

	// The rest of the block is stored as usual: only the conflict is held back.
	committedHash := ethTxHash(t, committed)
	got, err = chain.Store.GetTransactionByHash(context.Background(), committedHash.Bytes())
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, blocks.StatusCommitted, got.FabricTxStatus)
}

// The committer's raw code and its name reach the domain model. They matter
// because blocks.Status collapses every code at or above 100 into
// StatusMalformed, and a dropped transaction's log line is the only record the
// gateway keeps of it — so without these it could not say which malformation
// occurred.
func TestConvertToDomain_CarriesRawCodeAndReason(t *testing.T) {
	key := newKey(t)
	ethb := marshaledEthTx(t, key, common.HexToAddress("0x2222222222222222222222222222222222222222"), big.NewInt(1))

	btx := blocks.Transaction{
		ID:        "tx-rejected",
		EventName: co.ProposalTypeEVMTx,
		InputArgs: [][]byte{ethb},
		Payload:   succeededPayload(t),
	}
	// SetStatus is how both block paths record the verdict: the neutral status
	// plus the ledger's own code and name.
	btx.SetStatus(blocks.StatusMalformed, 109, "MALFORMED_BLIND_WRITES_NOT_ALLOWED")

	ebl, err := ConvertToDomain(blocks.Block{Number: 1, Hash: make([]byte, 32), Transactions: []blocks.Transaction{btx}})
	require.NoError(t, err)
	require.Len(t, ebl.Transactions, 1)

	got := ebl.Transactions[0]
	assert.Equal(t, blocks.StatusMalformed, got.FabricTxStatus)
	assert.Equal(t, int32(109), got.FabricRawCode)
	assert.Equal(t, "MALFORMED_BLIND_WRITES_NOT_ALLOWED", got.FabricReason)
}

// No rejection of any kind is stored, so none of them can be served as a
// receipt. A status-0 receipt asserts that the transaction ran and its nonce was
// spent, and a rejection did neither.
//
// The table is every non-valid status rather than the three that used to be
// stored, because the filter's job is to fail closed: a status the SDK gains
// later must fail this test rather than quietly acquire a receipt.
//
// StatusUnknown is the one exception, and has its own test below: it is not a
// verdict the gateway can reason about but the absence of one, which a debug
// build now stops on rather than drops.
func TestChain_Handle_RejectionsAreNotStored(t *testing.T) {
	for _, status := range []blocks.Status{
		blocks.StatusInvalidSignature,
		blocks.StatusMVCCConflict,
		blocks.StatusDuplicateTxID,
		blocks.StatusMalformed,
		blocks.StatusUnrecognized,
		blocks.StatusEndorsementPolicyFailure,
	} {
		t.Run(status.String(), func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "gateway.db")
			chain, err := NewChain(dbPath)
			require.NoError(t, err)
			t.Cleanup(func() { _ = chain.Close() })

			key := newKey(t)
			ethb := marshaledEthTx(t, key, common.HexToAddress("0x1111111111111111111111111111111111111111"), big.NewInt(100))
			require.NoError(t, chain.Handle(context.Background(), blocks.Block{
				Number: 1,
				Hash:   make([]byte, 32),
				Transactions: []blocks.Transaction{{
					ID:        "tx-failed",
					Status:    status,
					EventName: co.ProposalTypeEVMTx,
					InputArgs: [][]byte{ethb},
					Payload:   succeededPayload(t),
				}},
			}))

			got, err := chain.Store.GetTransactionByHash(context.Background(), ethTxHash(t, ethb).Bytes())
			require.NoError(t, err)
			require.Nil(t, got,
				"a rejected transaction consumed no nonce, so it must not be servable as a receipt")

			// The block itself is still stored even when every transaction in it was
			// rejected, which is what keeps the synchronizer's resume point moving.
			tip, err := chain.Store.BlockNumber(context.Background())
			require.NoError(t, err)
			assert.Equal(t, uint64(1), tip, "the block must be stored even with no transactions in it")
		})
	}
}

// A transaction carrying StatusUnknown is not a rejection: it is a missing
// verdict, which the gateway has no way to turn into any Ethereum answer. The
// reachable cause is a delivered block whose tx-filter metadata is shorter than
// its transaction list (the SDK's statusForTx reports exactly this status with
// the reason "missing tx filter entry"), so a block it cannot read the verdicts
// out of is one it must not derive receipts from at all.
//
// A debug build therefore stops on it, before anything is stored. A release build
// logs, drops the row and keeps the block, so the synchronizer still advances
// rather than wedging a production gateway on a malformed block.
func TestChain_Handle_NoStatusStopsDebugBuilds(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "gateway.db")
	chain, err := NewChain(dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chain.Close() })

	key := newKey(t)
	ethb := marshaledEthTx(t, key, common.HexToAddress("0x1111111111111111111111111111111111111111"), big.NewInt(100))
	b := blocks.Block{
		Number: 1,
		Hash:   make([]byte, 32),
		Transactions: []blocks.Transaction{{
			ID:        "tx-no-status",
			Status:    blocks.StatusUnknown,
			EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{ethb},
			Payload:   succeededPayload(t),
		}},
	}

	if co.DebugBuild {
		require.Panics(t, func() { _ = chain.Handle(ctx, b) },
			"a block whose verdicts the gateway cannot read must stop it, not be turned into receipts")
		// The panic precedes InsertBlock, so the block does not land either: this is
		// a handler that did not complete, not one that completed partially.
		tip, err := chain.Store.BlockNumber(ctx)
		require.NoError(t, err)
		assert.Zero(t, tip, "nothing is stored when the handler stops")
		return
	}

	require.NoError(t, chain.Handle(ctx, b))
	got, err := chain.Store.GetTransactionByHash(ctx, ethTxHash(t, ethb).Bytes())
	require.NoError(t, err)
	require.Nil(t, got, "a transaction with no verdict must not be servable as a receipt")
	tip, err := chain.Store.BlockNumber(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), tip, "release builds keep the block so the synchronizer advances")
}

// The stored block's gas equals its last stored receipt's cumulative gas, with
// an MVCC conflict (dropped, retried later) adding nothing.
func TestChain_Handle_StoresBlockGasUsed(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "gateway.db")
	chain, err := NewChain(dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chain.Close() })

	key := newKey(t)
	to := common.HexToAddress("0x1111111111111111111111111111111111111111")
	tx := func(id string, nonce uint64, status blocks.Status, gas uint64) (blocks.Transaction, []byte) {
		signed, err := types.SignTx(types.NewTransaction(nonce, to, big.NewInt(1), 21000, big.NewInt(0), nil), types.HomesteadSigner{}, key)
		require.NoError(t, err)
		raw, err := signed.MarshalBinary()
		require.NoError(t, err)
		return blocks.Transaction{
			ID: id, Number: int64(nonce), Status: status, EventName: co.ProposalTypeEVMTx,
			InputArgs: [][]byte{raw}, Payload: execPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, gas),
		}, raw
	}
	alice, _ := tx("alice", 0, blocks.StatusCommitted, 21000)
	carol, _ := tx("carol", 1, blocks.StatusMVCCConflict, 50000)
	dave, daveRaw := tx("dave", 2, blocks.StatusCommitted, 21000)

	require.NoError(t, chain.Handle(context.Background(), blocks.Block{
		Number:       1,
		Hash:         make([]byte, 32),
		Transactions: []blocks.Transaction{alice, carol, dave},
	}))

	stored, err := chain.Store.GetBlockByNumber(context.Background(), 1, false)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Equal(t, uint64(42000), stored.GasUsed)

	last, err := chain.Store.GetTransactionByHash(context.Background(), ethTxHash(t, daveRaw).Bytes())
	require.NoError(t, err)
	require.NotNil(t, last)
	assert.Equal(t, stored.GasUsed, last.CumulativeGasUsed, "block gas must equal the last receipt's cumulative gas")
}

// ethTxHash recovers the Ethereum hash from marshalled transaction bytes.
func ethTxHash(t *testing.T, raw []byte) common.Hash {
	t.Helper()
	tx := new(types.Transaction)
	require.NoError(t, tx.UnmarshalBinary(raw))
	return tx.Hash()
}
