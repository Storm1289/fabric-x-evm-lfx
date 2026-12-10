/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package common

import (
	"fmt"

	"github.com/hyperledger/fabric-x-evm/api/endorsementpb"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"google.golang.org/protobuf/proto"
)

// EVMTx returns the Ethereum transaction bytes of tx, or false if tx is not an
// EVM transaction.
func EVMTx(tx blocks.Transaction) ([]byte, bool) {
	if tx.EventName != ProposalTypeEVMTx || len(tx.InputArgs) != 1 {
		return nil, false
	}
	return tx.InputArgs[0], true
}

// MarshalExecutionMetadata encodes the execution outcome for a transaction's
// Payload. Encoding is deterministic so every endorser produces the same bytes.
func MarshalExecutionMetadata(md *endorsementpb.ExecutionMetadata) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(md)
}

// UnmarshalExecutionMetadata decodes the execution outcome from a transaction's Payload.
func UnmarshalExecutionMetadata(payload []byte) (*endorsementpb.ExecutionMetadata, error) {
	md := &endorsementpb.ExecutionMetadata{}
	if err := proto.Unmarshal(payload, md); err != nil {
		return nil, err
	}
	return md, nil
}

// ExecutionOutcome reports whether a committed EVM transaction succeeded and the
// gas it used. A transaction Fabric did not commit never ran on-chain, so it used
// no gas; neither did one whose Payload does not decode.
func ExecutionOutcome(tx blocks.Transaction) (succeeded bool, gasUsed uint64) {
	if !tx.Valid() {
		return false, 0
	}
	md, err := UnmarshalExecutionMetadata(tx.Payload)
	if err != nil {
		return false, 0
	}
	return md.GetStatus() == endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, md.GetGasUsed()
}

// Log is an EVM log emitted by a transaction.
type Log struct {
	Address []byte
	Topics  [][]byte
	Data    []byte
}

// MarshalLogs encodes a transaction's logs for its Event. Encoding is
// deterministic so every endorser produces the same bytes.
func MarshalLogs(logs []Log) ([]byte, error) {
	pb := &endorsementpb.Logs{Logs: make([]*endorsementpb.Log, len(logs))}
	for i, l := range logs {
		pb.Logs[i] = &endorsementpb.Log{Address: l.Address, Topics: l.Topics, Data: l.Data}
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(pb)
}

// UnmarshalLogs converts a transaction's event payload back to a list of logs.
// Only a successful transaction carries logs.
func UnmarshalLogs(event []byte) ([]Log, error) {
	pb := &endorsementpb.Logs{}
	if err := proto.Unmarshal(event, pb); err != nil {
		return nil, err
	}
	logs := make([]Log, len(pb.GetLogs()))
	for i, l := range pb.GetLogs() {
		logs[i] = Log{Address: l.GetAddress(), Topics: l.GetTopics(), Data: l.GetData()}
	}
	return logs, nil
}

// EVMTxs returns the Ethereum transaction bytes of a batch tx, one per arg in
// order, or false if tx is not an EVM transaction.
func EVMTxs(tx blocks.Transaction) ([][]byte, bool) {
	if tx.EventName != ProposalTypeEVMTx || len(tx.InputArgs) == 0 {
		return nil, false
	}
	return tx.InputArgs, true
}

// MarshalBatchExecutionMetadata encodes one execution outcome per Ethereum
// transaction for a batch's Payload. Encoding is deterministic.
func MarshalBatchExecutionMetadata(mds []*endorsementpb.ExecutionMetadata) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(&endorsementpb.BatchExecutionMetadata{Txs: mds})
}

// UnmarshalBatchExecutionMetadata decodes the execution outcomes from a batch's Payload.
func UnmarshalBatchExecutionMetadata(payload []byte) ([]*endorsementpb.ExecutionMetadata, error) {
	pb := &endorsementpb.BatchExecutionMetadata{}
	if err := proto.Unmarshal(payload, pb); err != nil {
		return nil, err
	}
	return pb.GetTxs(), nil
}

// MarshalBatchLogs encodes the logs of each Ethereum transaction for a batch's
// Event. Encoding is deterministic.
func MarshalBatchLogs(logs [][]Log) ([]byte, error) {
	pb := &endorsementpb.BatchLogs{Txs: make([]*endorsementpb.Logs, len(logs))}
	for i, txLogs := range logs {
		pb.Txs[i] = &endorsementpb.Logs{Logs: make([]*endorsementpb.Log, len(txLogs))}
		for j, l := range txLogs {
			pb.Txs[i].Logs[j] = &endorsementpb.Log{Address: l.Address, Topics: l.Topics, Data: l.Data}
		}
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(pb)
}

// UnmarshalBatchLogs decodes the logs of each Ethereum transaction from a batch's Event.
func UnmarshalBatchLogs(event []byte) ([][]Log, error) {
	pb := &endorsementpb.BatchLogs{}
	if err := proto.Unmarshal(event, pb); err != nil {
		return nil, err
	}
	logs := make([][]Log, len(pb.GetTxs()))
	for i, txLogs := range pb.GetTxs() {
		logs[i] = make([]Log, len(txLogs.GetLogs()))
		for j, l := range txLogs.GetLogs() {
			logs[i][j] = Log{Address: l.GetAddress(), Topics: l.GetTopics(), Data: l.GetData()}
		}
	}
	return logs, nil
}

// BatchTx is one Ethereum transaction of a batch with its execution outcome and logs.
type BatchTx struct {
	Raw      []byte
	Metadata *endorsementpb.ExecutionMetadata
	Logs     []Log
}

// DecodeBatch decodes every Ethereum transaction of an EVM batch tx with its
// outcome and logs. The args, metadata and logs must have the same count.
func DecodeBatch(tx blocks.Transaction) ([]BatchTx, error) {
	raws, ok := EVMTxs(tx)
	if !ok {
		return nil, fmt.Errorf("not an EVM transaction")
	}
	mds, err := UnmarshalBatchExecutionMetadata(tx.Payload)
	if err != nil {
		return nil, fmt.Errorf("decode batch metadata: %w", err)
	}
	logs, err := UnmarshalBatchLogs(tx.Event)
	if err != nil {
		return nil, fmt.Errorf("decode batch logs: %w", err)
	}
	if len(mds) != len(raws) || len(logs) != len(raws) {
		return nil, fmt.Errorf("batch count mismatch: %d txs, %d metadata, %d logs", len(raws), len(mds), len(logs))
	}
	out := make([]BatchTx, len(raws))
	for i := range raws {
		out[i] = BatchTx{Raw: raws[i], Metadata: mds[i], Logs: logs[i]}
	}
	return out, nil
}
