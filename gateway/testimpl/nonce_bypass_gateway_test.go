/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package testimpl

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/hyperledger/fabric-x-evm/gateway/core"
)

// recordingQueue records what reaches the queue and fails Enqueue with err.
type recordingQueue struct {
	core.TxQueueInterface
	got []*types.Transaction
	err error
}

func (q *recordingQueue) Enqueue(tx *types.Transaction) error {
	q.got = append(q.got, tx)
	return q.err
}

// A transaction goes straight to the queue, whatever its nonce.
func TestNonceBypassGateway_EnqueuesWithoutValidation(t *testing.T) {
	q := &recordingQueue{}
	gw := NewNonceBypassGateway(&core.Gateway{TxQueue: q})
	tx := types.NewTransaction(99, testToAddr, big.NewInt(0), 21_000, big.NewInt(0), nil)

	if err := gw.SendTransaction(context.Background(), tx); err != nil {
		t.Fatalf("SendTransaction: %v", err)
	}
	if len(q.got) != 1 || q.got[0] != tx {
		t.Fatalf("queue got %v, want the transaction", q.got)
	}
}

// A queue refusal is returned to the caller.
func TestNonceBypassGateway_ReturnsQueueError(t *testing.T) {
	want := errors.New("queue full")
	gw := NewNonceBypassGateway(&core.Gateway{TxQueue: &recordingQueue{err: want}})
	tx := types.NewTransaction(0, testToAddr, big.NewInt(0), 21_000, big.NewInt(0), nil)

	if err := gw.SendTransaction(context.Background(), tx); !errors.Is(err, want) {
		t.Errorf("SendTransaction error = %v, want %v", err, want)
	}
}
