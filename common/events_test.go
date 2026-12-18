/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package common

import (
	"bytes"
	"testing"

	"github.com/hyperledger/fabric-x-evm/api/endorsementpb"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"google.golang.org/protobuf/proto"
)

// ---- batch format ----

func TestEVMTxs(t *testing.T) {
	a, b, c := []byte{0xaa}, []byte{0xbb}, []byte{0xcc}
	tests := []struct {
		name string
		tx   blocks.Transaction
		want [][]byte
		ok   bool
	}{
		{"one tx", blocks.Transaction{EventName: ProposalTypeEVMTx, InputArgs: [][]byte{a}}, [][]byte{a}, true},
		{"three txs in order", blocks.Transaction{EventName: ProposalTypeEVMTx, InputArgs: [][]byte{a, b, c}}, [][]byte{a, b, c}, true},
		{"other event name", blocks.Transaction{EventName: "event", InputArgs: [][]byte{a}}, nil, false},
		{"no args", blocks.Transaction{EventName: ProposalTypeEVMTx}, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := EVMTxs(tt.tx)
			if ok != tt.ok {
				t.Fatalf("ok = %v, want %v", ok, tt.ok)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got %d txs, want %d", len(got), len(tt.want))
			}
			for i := range tt.want {
				if !bytes.Equal(got[i], tt.want[i]) {
					t.Errorf("tx[%d] = %x, want %x", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func batchMetadata() []*endorsementpb.ExecutionMetadata {
	return []*endorsementpb.ExecutionMetadata{
		{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, GasUsed: 21_000, Timestamp: 1_700_000_000},
		{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED, Reason: []byte{0x08, 0xc3, 0x79, 0xa0}, GasUsed: 30_000, Timestamp: 1_700_000_000},
		{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_EXEC_FAILED, GasUsed: 50_000, Timestamp: 1_700_000_000},
	}
}

// The second tx reverted, so it has no logs; its empty entry keeps its position.
func batchLogs() [][]Log {
	return [][]Log{
		{{Address: []byte{0x01}, Topics: [][]byte{{0x0a}}, Data: []byte{0xff}}},
		{},
		{{Address: []byte{0x02}}, {Address: []byte{0x03}, Data: []byte{0xee}}},
	}
}

func TestBatchExecutionMetadata_RoundTrip(t *testing.T) {
	in := batchMetadata()
	payload, err := MarshalBatchExecutionMetadata(in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := UnmarshalBatchExecutionMetadata(payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(in) {
		t.Fatalf("got %d entries, want %d", len(got), len(in))
	}
	for i := range in {
		if !proto.Equal(got[i], in[i]) {
			t.Errorf("entry %d = %v, want %v", i, got[i], in[i])
		}
	}
}

func TestBatchLogs_RoundTrip(t *testing.T) {
	in := batchLogs()
	event, err := MarshalBatchLogs(in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := UnmarshalBatchLogs(event)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(in) {
		t.Fatalf("got %d entries, want %d", len(got), len(in))
	}
	for i := range in {
		if len(got[i]) != len(in[i]) {
			t.Fatalf("entry %d has %d logs, want %d", i, len(got[i]), len(in[i]))
		}
		for j := range in[i] {
			if !bytes.Equal(got[i][j].Address, in[i][j].Address) || !bytes.Equal(got[i][j].Data, in[i][j].Data) || len(got[i][j].Topics) != len(in[i][j].Topics) {
				t.Errorf("entry %d log %d = %+v, want %+v", i, j, got[i][j], in[i][j])
			}
		}
	}
}

// Txs without logs still count, so the logs line up with the args.
func TestBatchLogs_EmptyEntriesKeepCount(t *testing.T) {
	event, err := MarshalBatchLogs([][]Log{{}, {}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := UnmarshalBatchLogs(event)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Errorf("got %d entries, want 2", len(got))
	}
}

func TestBatch_InvalidInput(t *testing.T) {
	bad := []byte{0xff, 0xff, 0xff}
	if _, err := UnmarshalBatchExecutionMetadata(bad); err == nil {
		t.Error("metadata: expected error for invalid input")
	}
	if _, err := UnmarshalBatchLogs(bad); err == nil {
		t.Error("logs: expected error for invalid input")
	}
}

func batchTx(t *testing.T, args [][]byte, mds []*endorsementpb.ExecutionMetadata, logs [][]Log) blocks.Transaction {
	t.Helper()
	payload, err := MarshalBatchExecutionMetadata(mds)
	if err != nil {
		t.Fatal(err)
	}
	event, err := MarshalBatchLogs(logs)
	if err != nil {
		t.Fatal(err)
	}
	return blocks.Transaction{EventName: ProposalTypeEVMTx, InputArgs: args, Payload: payload, Event: event}
}

func TestDecodeBatch(t *testing.T) {
	args := [][]byte{{0xaa}, {0xbb}, {0xcc}}
	mds, logs := batchMetadata(), batchLogs()

	got, err := DecodeBatch(batchTx(t, args, mds, logs))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(args) {
		t.Fatalf("got %d txs, want %d", len(got), len(args))
	}
	for i := range args {
		if !bytes.Equal(got[i].Raw, args[i]) {
			t.Errorf("tx %d raw = %x, want %x", i, got[i].Raw, args[i])
		}
		if !proto.Equal(got[i].Metadata, mds[i]) {
			t.Errorf("tx %d metadata = %v, want %v", i, got[i].Metadata, mds[i])
		}
		if len(got[i].Logs) != len(logs[i]) {
			t.Errorf("tx %d has %d logs, want %d", i, len(got[i].Logs), len(logs[i]))
		}
	}
}

func TestDecodeBatch_Errors(t *testing.T) {
	args := [][]byte{{0xaa}, {0xbb}, {0xcc}}
	mds, logs := batchMetadata(), batchLogs()
	badPayload := batchTx(t, args, mds, logs)
	badPayload.Payload = []byte{0xff, 0xff, 0xff}
	badEvent := batchTx(t, args, mds, logs)
	badEvent.Event = []byte{0xff, 0xff, 0xff}
	notEVM := batchTx(t, args, mds, logs)
	notEVM.EventName = "event"

	tests := []struct {
		name string
		tx   blocks.Transaction
	}{
		{"fewer metadata than txs", batchTx(t, args, mds[:2], logs)},
		{"fewer logs than txs", batchTx(t, args, mds, logs[:2])},
		{"more metadata than txs", batchTx(t, args[:2], mds, logs[:2])},
		{"no args", batchTx(t, nil, nil, nil)},
		{"not an EVM transaction", notEVM},
		{"payload does not decode", badPayload},
		{"event does not decode", badEvent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeBatch(tt.tx); err == nil {
				t.Error("expected an error")
			}
		})
	}
}

// ---- EthTxs ----

func TestEthTxs_Outcome(t *testing.T) {
	raw := []byte{0xaa}
	one := func(status endorsementpb.ExecutionStatus, gas uint64) []*endorsementpb.ExecutionMetadata {
		return []*endorsementpb.ExecutionMetadata{{Status: status, GasUsed: gas}}
	}
	committed := func(mds []*endorsementpb.ExecutionMetadata) blocks.Transaction {
		tx := batchTx(t, [][]byte{raw}, mds, [][]Log{{}})
		tx.Status = blocks.StatusCommitted
		return tx
	}
	mvcc := committed(one(endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000))
	mvcc.Status = blocks.StatusMVCCConflict
	noPayload := committed(one(endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000))
	noPayload.Payload = nil
	badPayload := committed(one(endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000))
	badPayload.Payload = []byte{0xff, 0xff}

	tests := []struct {
		name      string
		tx        blocks.Transaction
		succeeded bool
		gas       uint64
	}{
		{"success", committed(one(endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000)), true, 21000},
		{"revert", committed(one(endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED, 30000)), false, 30000},
		{"exec failure", committed(one(endorsementpb.ExecutionStatus_EXECUTION_STATUS_EXEC_FAILED, 50000)), false, 50000},
		{"not committed", mvcc, false, 0},
		{"no payload", noPayload, false, 0},
		{"bad payload", badPayload, false, 0},
		{"fewer metadata than txs", committed(nil), false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok, err := EthTxs(tt.tx)
			if err != nil || !ok {
				t.Fatalf("ok = %v, err = %v", ok, err)
			}
			if len(got) != 1 || !bytes.Equal(got[0].Raw, raw) {
				t.Fatalf("got %+v, want one entry with the raw tx", got)
			}
			if got[0].Succeeded != tt.succeeded || got[0].GasUsed != tt.gas {
				t.Errorf("got (%v, %d), want (%v, %d)", got[0].Succeeded, got[0].GasUsed, tt.succeeded, tt.gas)
			}
		})
	}
}

// Only the tx that succeeded keeps its logs; the others keep their position.
func TestEthTxs_Batch(t *testing.T) {
	args := [][]byte{{0xaa}, {0xbb}, {0xcc}}
	logs := [][]Log{
		{{Address: []byte{0x01}}},
		{{Address: []byte{0x02}}},
		{{Address: []byte{0x03}}},
	}
	tx := batchTx(t, args, batchMetadata(), logs)
	tx.Status = blocks.StatusCommitted

	got, ok, err := EthTxs(tx)
	if err != nil || !ok {
		t.Fatalf("ok = %v, err = %v", ok, err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d entries, want 3", len(got))
	}
	wantGas := []uint64{21_000, 30_000, 50_000}
	for i := range args {
		if !bytes.Equal(got[i].Raw, args[i]) || got[i].GasUsed != wantGas[i] {
			t.Errorf("entry %d = %+v, want raw %x gas %d", i, got[i], args[i], wantGas[i])
		}
	}
	if !got[0].Succeeded || len(got[0].Logs) != 1 || !bytes.Equal(got[0].Logs[0].Address, []byte{0x01}) {
		t.Errorf("entry 0 = %+v, want success with its log", got[0])
	}
	for i := 1; i < 3; i++ {
		if got[i].Succeeded || got[i].Logs != nil {
			t.Errorf("entry %d = %+v, want no success and no logs", i, got[i])
		}
	}
}

func TestEthTxs_NotEVM(t *testing.T) {
	for _, tx := range []blocks.Transaction{
		{EventName: "event", InputArgs: [][]byte{{0xaa}}},
		{EventName: ProposalTypeEVMTx},
	} {
		if got, ok, err := EthTxs(tx); ok || got != nil || err != nil {
			t.Errorf("EthTxs(%+v) = (%v, %v, %v), want not EVM", tx, got, ok, err)
		}
	}
}

// A committed tx carries no logs when nothing succeeded or its Event is empty.
func TestEthTxs_NoLogs(t *testing.T) {
	success := []*endorsementpb.ExecutionMetadata{{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS}}
	reverted := []*endorsementpb.ExecutionMetadata{{Status: endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED}}
	emptyEvent := batchTx(t, [][]byte{{0xaa}}, success, nil)
	emptyEvent.Event = nil
	badEventReverted := batchTx(t, [][]byte{{0xaa}}, reverted, nil)
	badEventReverted.Event = []byte{0xff, 0xff}

	for name, tx := range map[string]blocks.Transaction{"empty event": emptyEvent, "bad event, nothing succeeded": badEventReverted} {
		tx.Status = blocks.StatusCommitted
		got, _, err := EthTxs(tx)
		if err != nil || len(got) != 1 || got[0].Logs != nil {
			t.Errorf("%s: got (%+v, %v), want one entry without logs", name, got, err)
		}
	}
}

func TestEthTxs_LogErrors(t *testing.T) {
	args := [][]byte{{0xaa}, {0xbb}}
	mds := batchMetadata()[:2]
	badEvent := batchTx(t, args, mds, [][]Log{{}, {}})
	badEvent.Event = []byte{0xff, 0xff}

	for name, tx := range map[string]blocks.Transaction{
		"event does not decode": badEvent,
		"fewer logs than txs":   batchTx(t, args, mds, [][]Log{{}}),
	} {
		tx.Status = blocks.StatusCommitted
		if _, ok, err := EthTxs(tx); !ok || err == nil {
			t.Errorf("%s: ok = %v, err = %v, want an error", name, ok, err)
		}
	}
}
