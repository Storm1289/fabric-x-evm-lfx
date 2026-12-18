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

// Log is an EVM log emitted by a transaction.
type Log struct {
	Address []byte
	Topics  [][]byte
	Data    []byte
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

// EthTx is one Ethereum transaction of a committed EVM transaction.
type EthTx struct {
	Raw       []byte
	Succeeded bool
	GasUsed   uint64
	// Logs are set only for a transaction that succeeded.
	Logs []Log
}

// EthTxs returns the Ethereum transactions of a committed EVM tx in order, or
// false if tx is not one. A tx Fabric did not commit, or whose Payload does not
// decode, ran nothing on-chain: its entries carry no outcome, gas or logs. Logs
// that do not decode for a tx that succeeded are an error.
func EthTxs(tx blocks.Transaction) ([]EthTx, bool, error) {
	raws, ok := EVMTxs(tx)
	if !ok {
		return nil, false, nil
	}
	out := make([]EthTx, len(raws))
	for i, raw := range raws {
		out[i] = EthTx{Raw: raw}
	}
	if !tx.Valid() {
		return out, true, nil
	}
	mds, err := UnmarshalBatchExecutionMetadata(tx.Payload)
	if err != nil || len(mds) != len(raws) {
		return out, true, nil
	}
	succeeded := false
	for i, md := range mds {
		out[i].Succeeded = md.GetStatus() == endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS
		out[i].GasUsed = md.GetGasUsed()
		succeeded = succeeded || out[i].Succeeded
	}
	if !succeeded || len(tx.Event) == 0 {
		return out, true, nil
	}
	logs, err := UnmarshalBatchLogs(tx.Event)
	if err != nil {
		return nil, true, fmt.Errorf("decode logs: %w", err)
	}
	if len(logs) != len(raws) {
		return nil, true, fmt.Errorf("batch count mismatch: %d txs, %d logs", len(raws), len(logs))
	}
	for i := range out {
		if out[i].Succeeded {
			out[i].Logs = logs[i]
		}
	}
	return out, true, nil
}
