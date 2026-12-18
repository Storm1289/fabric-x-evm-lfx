/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package filters

import (
	"context"
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	gethfilters "github.com/ethereum/go-ethereum/eth/filters"
	"github.com/hyperledger/fabric-x-evm/api/endorsementpb"
	fc "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-sdk/blocks"
)

func mustEthTxBytes(t *testing.T) []byte {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	to := common.HexToAddress("0x1111111111111111111111111111111111111111")
	signer := types.LatestSignerForChainID(big.NewInt(1337))
	tx, err := types.SignNewTx(key, signer, &types.LegacyTx{
		Nonce:    0,
		To:       &to,
		Gas:      21000,
		GasPrice: big.NewInt(1),
		Value:    big.NewInt(0),
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := tx.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func mustLogEvents(t *testing.T, logs []fc.Log) []byte {
	t.Helper()
	// The SDK carries the endorsement's event through verbatim, so a successful
	// transaction's event bytes are its logs in the batch format, as a batch of one.
	payload, err := fc.MarshalBatchLogs([][]fc.Log{logs})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

const succeeded = endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS

func mustPayload(t *testing.T, status endorsementpb.ExecutionStatus) []byte {
	t.Helper()
	b, err := fc.MarshalBatchExecutionMetadata([]*endorsementpb.ExecutionMetadata{{Status: status}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func bytes32(b byte) []byte {
	h := make([]byte, 32)
	h[31] = b
	return h
}

func TestLogsFromBlock_HappyAndSkips(t *testing.T) {
	addr := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	topic := common.HexToHash("0xdead")
	rawTx := mustEthTxBytes(t)
	events := mustLogEvents(t, []fc.Log{{
		Address: addr.Bytes(),
		Topics:  [][]byte{topic.Bytes()},
		Data:    []byte{0x01},
	}})

	b := blocks.Block{
		Number: 5,
		Hash:   bytes32(0x55),
		Transactions: []blocks.Transaction{
			{
				Number:    0,
				Status:    blocks.StatusCommitted,
				InputArgs: [][]byte{[]byte("nope")},
			},
			{
				Number:    1,
				Status:    blocks.StatusMVCCConflict,
				EventName: fc.ProposalTypeEVMTx,
				InputArgs: [][]byte{rawTx},
				Payload:   mustPayload(t, succeeded),
				Event:     events,
			},
			{
				Number:    2,
				Status:    blocks.StatusCommitted,
				EventName: fc.ProposalTypeEVMTx,
				InputArgs: [][]byte{rawTx},
				Payload:   mustPayload(t, succeeded),
			},
			{
				Number:    3,
				Status:    blocks.StatusCommitted,
				EventName: fc.ProposalTypeEVMTx,
				InputArgs: [][]byte{[]byte("not-rlp")},
				Payload:   mustPayload(t, succeeded),
				Event:     events,
			},
			{
				Number:    4,
				Status:    blocks.StatusCommitted,
				EventName: fc.ProposalTypeEVMTx,
				InputArgs: [][]byte{rawTx},
				Payload:   mustPayload(t, succeeded),
				Event:     events,
			},
		},
	}

	got := logsFromBlock(b)
	if len(got) != 1 {
		t.Fatalf("len=%d want 1", len(got))
	}
	if got[0].Address != addr || got[0].BlockNumber != 5 || got[0].Index != 0 {
		t.Fatalf("got %+v", got[0])
	}
	if got[0].Topics[0] != topic {
		t.Fatalf("topic = %s", got[0].Topics[0])
	}
	if got[0].BlockHash != common.BytesToHash(bytes32(0x55)) {
		t.Fatalf("block hash = %s", got[0].BlockHash)
	}
}

// Live filter logs must carry the block timestamp, same as eth_getLogs after #210.
func TestLogsFromBlock_SetsBlockTimestamp(t *testing.T) {
	addr := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	rawTx := mustEthTxBytes(t)
	events := mustLogEvents(t, []fc.Log{{
		Address: addr.Bytes(),
		Topics:  [][]byte{common.HexToHash("0xdead").Bytes()},
		Data:    []byte{0x01},
	}})

	b := blocks.Block{
		Number:    5,
		Hash:      bytes32(0x55),
		Timestamp: 1700000123,
		Transactions: []blocks.Transaction{{
			Number:    1,
			Status:    blocks.StatusCommitted,
			EventName: fc.ProposalTypeEVMTx,
			InputArgs: [][]byte{rawTx},
			Payload:   mustPayload(t, succeeded),
			Event:     events,
		}},
	}

	got := logsFromBlock(b)
	if len(got) != 1 {
		t.Fatalf("len=%d want 1", len(got))
	}
	if got[0].BlockTimestamp != 1700000123 {
		t.Fatalf("BlockTimestamp=%d want 1700000123", got[0].BlockTimestamp)
	}
}

// A batch yields the logs of each Ethereum tx that succeeded, under its own hash,
// with log indexes running across the batch.
func TestLogsFromBlock_Batch(t *testing.T) {
	raws := [][]byte{mustEthTxBytes(t), mustEthTxBytes(t), mustEthTxBytes(t)}
	payload, err := fc.MarshalBatchExecutionMetadata([]*endorsementpb.ExecutionMetadata{
		{Status: succeeded},
		{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED},
		{Status: succeeded},
	})
	if err != nil {
		t.Fatal(err)
	}
	event, err := fc.MarshalBatchLogs([][]fc.Log{{{Address: []byte{0x01}}}, {}, {{Address: []byte{0x03}}, {Address: []byte{0x04}}}})
	if err != nil {
		t.Fatal(err)
	}
	b := blocks.Block{Number: 1, Hash: bytes32(1), Transactions: []blocks.Transaction{{
		Number: 0, Status: blocks.StatusCommitted, EventName: fc.ProposalTypeEVMTx,
		InputArgs: raws, Payload: payload, Event: event,
	}}}

	got := logsFromBlock(b)
	if len(got) != 3 {
		t.Fatalf("len=%d want 3", len(got))
	}
	hash := func(raw []byte) common.Hash {
		tx := new(types.Transaction)
		if err := tx.UnmarshalBinary(raw); err != nil {
			t.Fatal(err)
		}
		return tx.Hash()
	}
	want := []struct {
		addr byte
		tx   common.Hash
	}{{0x01, hash(raws[0])}, {0x03, hash(raws[2])}, {0x04, hash(raws[2])}}
	for i, w := range want {
		if got[i].Address != common.BytesToAddress([]byte{w.addr}) || got[i].TxHash != w.tx || got[i].Index != uint(i) {
			t.Errorf("log %d = addr %s tx %s index %d, want addr %x tx %s index %d", i, got[i].Address, got[i].TxHash, got[i].Index, w.addr, w.tx, i)
		}
	}
}

// Only a successful execution emits logs, whatever the event carries.
func TestLogsFromBlock_UnsuccessfulSkipped(t *testing.T) {
	rawTx := mustEthTxBytes(t)
	events := mustLogEvents(t, []fc.Log{{Address: common.HexToAddress("0xaa").Bytes()}})
	for name, payload := range map[string][]byte{
		"revert":       mustPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED),
		"exec failure": mustPayload(t, endorsementpb.ExecutionStatus_EXECUTION_STATUS_EXEC_FAILED),
		"no payload":   nil,
		"bad payload":  {0xff, 0xff},
	} {
		t.Run(name, func(t *testing.T) {
			b := blocks.Block{
				Number: 1,
				Hash:   bytes32(1),
				Transactions: []blocks.Transaction{{
					Number:    0,
					Status:    blocks.StatusCommitted,
					EventName: fc.ProposalTypeEVMTx,
					InputArgs: [][]byte{rawTx},
					Payload:   payload,
					Event:     events,
				}},
			}
			if got := logsFromBlock(b); len(got) != 0 {
				t.Fatalf("want no logs, got %d", len(got))
			}
		})
	}
}

func TestMatchLogs_AddressTopicsAndRange(t *testing.T) {
	a := common.HexToAddress("0xaa")
	bAddr := common.HexToAddress("0xbb")
	t0 := common.HexToHash("0x01")
	t1 := common.HexToHash("0x02")
	logs := []*types.Log{
		{Address: a, BlockNumber: 10, Topics: []common.Hash{t0, t1}},
		{Address: bAddr, BlockNumber: 10, Topics: []common.Hash{t0}},
		{Address: a, BlockNumber: 20, Topics: []common.Hash{t0, t1}},
	}

	matched := matchLogs(logs, gethfilters.FilterCriteria{
		FromBlock: big.NewInt(10),
		ToBlock:   big.NewInt(10),
		Addresses: []common.Address{a},
		Topics:    [][]common.Hash{{t0}, {t1}},
	})
	if len(matched) != 1 || matched[0].BlockNumber != 10 {
		t.Fatalf("got %#v", matched)
	}

	matched = matchLogs(logs, gethfilters.FilterCriteria{
		Addresses: []common.Address{bAddr},
		Topics:    [][]common.Hash{{}, {t1}},
	})
	if len(matched) != 0 {
		t.Fatalf("topic length miss: %#v", matched)
	}

	matched = matchLogs(logs[:1], gethfilters.FilterCriteria{
		Topics: [][]common.Hash{{}},
	})
	if len(matched) != 1 {
		t.Fatalf("wildcard: %#v", matched)
	}
}

func TestLogFilter_LivePathViaHandle(t *testing.T) {
	api := NewFilterAPI(&stubLogs{head: 1})
	t.Cleanup(api.Close)

	addr := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	id, err := api.NewFilter(context.Background(), gethfilters.FilterCriteria{
		Addresses: []common.Address{addr},
	})
	if err != nil {
		t.Fatal(err)
	}

	rawTx := mustEthTxBytes(t)
	events := mustLogEvents(t, []fc.Log{{
		Address: addr.Bytes(),
		Topics:  [][]byte{common.HexToHash("0x01").Bytes()},
		Data:    []byte{0xab},
	}})
	miss := mustLogEvents(t, []fc.Log{{
		Address: common.HexToAddress("0xbb").Bytes(),
		Data:    []byte{0x00},
	}})

	_ = api.Handle(context.Background(), blocks.Block{
		Number: 3,
		Hash:   bytes32(3),
		Transactions: []blocks.Transaction{
			{Number: 0, Status: blocks.StatusCommitted, EventName: fc.ProposalTypeEVMTx, InputArgs: [][]byte{rawTx}, Payload: mustPayload(t, succeeded), Event: miss},
			{Number: 1, Status: blocks.StatusCommitted, EventName: fc.ProposalTypeEVMTx, InputArgs: [][]byte{rawTx}, Payload: mustPayload(t, succeeded), Event: events},
		},
	})

	got, err := api.GetFilterChanges(id)
	if err != nil {
		t.Fatal(err)
	}
	logs := got.([]*types.Log)
	if len(logs) != 1 || logs[0].Address != addr {
		t.Fatalf("got %#v", got)
	}
}
