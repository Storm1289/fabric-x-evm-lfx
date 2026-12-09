/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package app

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"

	"github.com/hyperledger/fabric-x-evm/gateway/testimpl"
)

// TestNewTestNode_PrefundsHardhatAccounts verifies issue #254: known Hardhat
// EOAs receive the default genesis balance on testnode startup so value
// transfers are not rejected with insufficient funds.
//
// The funding is a ledger transaction, so the network validates later
// transactions against it: a transfer from a funded account must commit, not
// hit an MVCC conflict on the sender's balance.
func TestNewTestNode_PrefundsHardhatAccounts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rc, ec := startHardhatTestNode(t, ctx)

	mgr, err := testimpl.DefaultTestAccounts()
	if err != nil {
		t.Fatalf("DefaultTestAccounts: %v", err)
	}

	// Funding runs once the node has synced, before it serves HTTP. The in-proc
	// client skips that wait, so poll until every account reads back funded.
	deadline := time.Now().Add(10 * time.Second)
	for _, addr := range mgr.Addresses {
		for {
			bal, err := ec.BalanceAt(ctx, addr, nil)
			if err != nil {
				t.Fatalf("BalanceAt(%s): %v", addr.Hex(), err)
			}
			if bal.Cmp(testimpl.DefaultTestAccountBalance) == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("balance of %s = %s, want %s", addr.Hex(), bal, testimpl.DefaultTestAccountBalance)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	from := mgr.Addresses[0]
	to := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	value := big.NewInt(1_000)
	var hash common.Hash
	if err := rc.CallContext(ctx, &hash, "eth_sendTransaction", map[string]any{
		"from":  from,
		"to":    to,
		"value": (*hexutil.Big)(value),
	}); err != nil {
		t.Fatalf("eth_sendTransaction: %v", err)
	}

	var receipt *types.Receipt
	for receipt == nil {
		receipt, err = ec.TransactionReceipt(ctx, hash)
		if err != nil {
			if ctx.Err() != nil {
				t.Fatalf("no receipt for %s: %v", hash.Hex(), err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if receipt.Status != types.ReceiptStatusSuccessful {
		t.Fatalf("transfer status = %d, want success", receipt.Status)
	}
	got, err := ec.BalanceAt(ctx, to, nil)
	if err != nil {
		t.Fatalf("BalanceAt(%s): %v", to.Hex(), err)
	}
	if got.Cmp(value) != 0 {
		t.Fatalf("recipient balance = %s, want %s", got, value)
	}
}
