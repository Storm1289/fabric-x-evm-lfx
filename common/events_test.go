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

func TestUnmarshalEvents(t *testing.T) {
	tests := []struct {
		name string
		logs []Log
	}{
		{
			name: "empty input",
			logs: nil,
		},
		{
			name: "single log",
			logs: []Log{
				{
					Address: []byte{0x01, 0x02, 0x03},
					Topics:  [][]byte{{0x0a, 0x0b}, {0x0c, 0x0d}},
					Data:    []byte{0xff, 0xfe},
				},
			},
		},
		{
			name: "multiple logs",
			logs: []Log{
				{
					Address: []byte{0x01},
					Topics:  [][]byte{{0x0a}},
					Data:    []byte{0xff},
				},
				{
					Address: []byte{0x02},
					Topics:  [][]byte{{0x0b}, {0x0c}},
					Data:    []byte{0xee, 0xdd},
				},
			},
		},
		{
			name: "log with empty fields",
			logs: []Log{
				{
					Address: []byte{},
					Topics:  [][]byte{},
					Data:    []byte{},
				},
			},
		},
		{
			name: "empty topic keeps its position",
			logs: []Log{
				{
					Address: []byte{0x01},
					Topics:  [][]byte{{0x0a}, {}, {0x0c}},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event, err := MarshalLogs(tt.logs)
			if err != nil {
				t.Fatal(err)
			}

			got, err := UnmarshalLogs(event)
			if err != nil {
				t.Fatalf("UnmarshalLogs() error = %v", err)
			}

			if len(got) != len(tt.logs) {
				t.Fatalf("got %d logs, want %d", len(got), len(tt.logs))
			}

			for i := range tt.logs {
				if !bytes.Equal(got[i].Address, tt.logs[i].Address) {
					t.Errorf("log[%d].Address = %v, want %v", i, got[i].Address, tt.logs[i].Address)
				}
				if len(got[i].Topics) != len(tt.logs[i].Topics) {
					t.Fatalf("log[%d].Topics length = %d, want %d", i, len(got[i].Topics), len(tt.logs[i].Topics))
				}
				for j := range tt.logs[i].Topics {
					if !bytes.Equal(got[i].Topics[j], tt.logs[i].Topics[j]) {
						t.Errorf("log[%d].Topics[%d] = %v, want %v", i, j, got[i].Topics[j], tt.logs[i].Topics[j])
					}
				}
				if !bytes.Equal(got[i].Data, tt.logs[i].Data) {
					t.Errorf("log[%d].Data = %v, want %v", i, got[i].Data, tt.logs[i].Data)
				}
			}
		})
	}
}

func TestUnmarshalEvents_InvalidInput(t *testing.T) {
	valid, err := MarshalLogs([]Log{{Address: []byte{0x01}, Data: []byte{0x02, 0x03}}})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		input []byte
	}{
		{
			name:  "not protobuf",
			input: []byte{0xff, 0xff, 0xff},
		},
		{
			name:  "truncated",
			input: valid[:len(valid)-1],
		},
		{
			name:  "json logs from before the protobuf encoding",
			input: []byte(`[{"Address":"AQ==","Topics":null,"Data":"AgM="}]`),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := UnmarshalLogs(tt.input)
			if err == nil {
				t.Error("expected error for invalid input")
			}
		})
	}
}

// ---- UnmarshalLogs: empty event ----

func TestUnmarshalLogs_EmptyInputReturnsEmptySlice(t *testing.T) {
	got, err := UnmarshalLogs(nil)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Errorf("want empty slice, got %v", got)
	}
}

func TestMarshalLogs_NoLogsIsEmptyEvent(t *testing.T) {
	event, err := MarshalLogs(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(event) != 0 {
		t.Errorf("event = %x, want empty", event)
	}
}

// ---- EVM transaction marker ----

func TestEVMTx(t *testing.T) {
	raw := []byte{0xaa, 0xbb}
	tests := []struct {
		name string
		tx   blocks.Transaction
		ok   bool
	}{
		{"evm tx", blocks.Transaction{EventName: ProposalTypeEVMTx, InputArgs: [][]byte{raw}}, true},
		{"other event name", blocks.Transaction{EventName: "event", InputArgs: [][]byte{raw}}, false},
		{"no event name", blocks.Transaction{InputArgs: [][]byte{raw}}, false},
		{"no args", blocks.Transaction{EventName: ProposalTypeEVMTx}, false},
		{"old two-arg layout", blocks.Transaction{EventName: ProposalTypeEVMTx, InputArgs: [][]byte{{0xfb}, raw}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := EVMTx(tt.tx)
			if ok != tt.ok {
				t.Fatalf("ok = %v, want %v", ok, tt.ok)
			}
			if ok && !bytes.Equal(got, raw) {
				t.Errorf("tx bytes = %x, want %x", got, raw)
			}
		})
	}
}

// ---- execution metadata ----

func TestExecutionMetadata_RoundTrip(t *testing.T) {
	in := &endorsementpb.ExecutionMetadata{
		Status:    endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED,
		Reason:    []byte{0x08, 0xc3, 0x79, 0xa0},
		GasUsed:   21_000,
		Timestamp: 1_700_000_000,
	}
	b, err := MarshalExecutionMetadata(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	out, err := UnmarshalExecutionMetadata(b)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !proto.Equal(in, out) {
		t.Errorf("round trip = %v, want %v", out, in)
	}

	// Every endorser must produce the same bytes for the same outcome.
	again, err := MarshalExecutionMetadata(in)
	if err != nil || !bytes.Equal(b, again) {
		t.Errorf("marshal is not stable: %x vs %x (err %v)", b, again, err)
	}
}

// An empty Payload decodes to the unspecified status, never to success.
func TestUnmarshalExecutionMetadata_EmptyIsUnspecified(t *testing.T) {
	md, err := UnmarshalExecutionMetadata(nil)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if md.GetStatus() != endorsementpb.ExecutionStatus_EXECUTION_STATUS_UNSPECIFIED {
		t.Errorf("status = %v, want unspecified", md.GetStatus())
	}
}

func TestExecutionOutcome(t *testing.T) {
	payload := func(status endorsementpb.ExecutionStatus, gas uint64) []byte {
		b, err := MarshalExecutionMetadata(&endorsementpb.ExecutionMetadata{Status: status, GasUsed: gas})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	tests := []struct {
		name      string
		tx        blocks.Transaction
		succeeded bool
		gas       uint64
	}{
		{"success", blocks.Transaction{Status: blocks.StatusCommitted, Payload: payload(endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000)}, true, 21000},
		{"revert", blocks.Transaction{Status: blocks.StatusCommitted, Payload: payload(endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED, 30000)}, false, 30000},
		{"exec failure", blocks.Transaction{Status: blocks.StatusCommitted, Payload: payload(endorsementpb.ExecutionStatus_EXECUTION_STATUS_EXEC_FAILED, 50000)}, false, 50000},
		{"not committed", blocks.Transaction{Status: blocks.StatusMVCCConflict, Payload: payload(endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 21000)}, false, 0},
		{"no payload", blocks.Transaction{Status: blocks.StatusCommitted}, false, 0},
		{"bad payload", blocks.Transaction{Status: blocks.StatusCommitted, Payload: []byte{0xff, 0xff}}, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			succeeded, gas := ExecutionOutcome(tt.tx)
			if succeeded != tt.succeeded || gas != tt.gas {
				t.Errorf("got (%v, %d), want (%v, %d)", succeeded, gas, tt.succeeded, tt.gas)
			}
		})
	}
}

func TestUnmarshalExecutionMetadata_InvalidInput(t *testing.T) {
	if _, err := UnmarshalExecutionMetadata([]byte{0xff, 0xff, 0xff}); err == nil {
		t.Error("expected error for invalid input")
	}
}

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
