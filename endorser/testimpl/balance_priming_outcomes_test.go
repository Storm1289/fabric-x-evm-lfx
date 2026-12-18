/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package testimpl

import (
	"math/big"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/hyperledger/fabric-x-evm/api/endorsementpb"
	fxcommon "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-evm/endorser/storage"
)

// Init code snippets: LOG0 with no data, then STOP, REVERT or an invalid opcode.
var (
	codeLogStop    = []byte{0x60, 0x00, 0x60, 0x00, 0xa0, 0x00}
	codeLogRevert  = []byte{0x60, 0x00, 0x60, 0x00, 0xa0, 0x60, 0x00, 0x60, 0x00, 0xfd}
	codeLogInvalid = []byte{0x60, 0x00, 0x60, 0x00, 0xa0, 0xfe}
	// Stores 0x2a in memory and reverts with that 32-byte word as the reason.
	codeRevertWithData = []byte{0x60, 0x2a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xfd}
)

func newTestExecutor(t *testing.T, cfg *BalancePrimingConfig) *BalancePrimingExecutor {
	t.Helper()
	ex, err := NewBalancePrimingExecutor(t.Context(), "testns", storage.NewLightKVS(8), testEVMConfig(), true, cfg, nil)
	if err != nil {
		t.Fatalf("NewBalancePrimingExecutor: %v", err)
	}
	t.Cleanup(func() { ex.Close() })
	return ex
}

func signedCreate(t *testing.T, nonce uint64, initCode []byte) *types.Transaction {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	tx, err := types.SignTx(types.NewContractCreation(nonce, big.NewInt(0), 100_000, big.NewInt(0), initCode),
		types.LatestSignerForChainID(big.NewInt(4011)), key)
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

// A revert or an exec failure is a committed outcome with a read-write set, not an error, as in execution.Endorse.
func TestBalancePrimingExecutor_Outcomes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		initCode   []byte
		want       endorsementpb.ExecutionStatus
		wantStatus int32
		wantLogs   bool
	}{
		{"success", codeLogStop, endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS, 200, true},
		{"revert", codeLogRevert, endorsementpb.ExecutionStatus_EXECUTION_STATUS_REVERTED, fxcommon.StatusEVMRevert, false},
		{"invalid opcode", codeLogInvalid, endorsementpb.ExecutionStatus_EXECUTION_STATUS_EXEC_FAILED, fxcommon.StatusExecFailure, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ex := newTestExecutor(t, nil)

			res, err := ex.Execute(signedCreate(t, 0, tc.initCode))
			if err != nil {
				t.Fatalf("Execute returned an error for a committed outcome: %v", err)
			}
			md := oneMetadata(t, res.Payload)
			if md.GetStatus() != tc.want {
				t.Errorf("status = %v, want %v", md.GetStatus(), tc.want)
			}
			if res.Status != tc.wantStatus {
				t.Errorf("result status = %d, want %d", res.Status, tc.wantStatus)
			}
			if md.GetTimestamp() != ex.BlockCtx.Time {
				t.Errorf("timestamp = %d, want %d", md.GetTimestamp(), ex.BlockCtx.Time)
			}
			if len(res.RWS.Writes) == 0 {
				t.Error("a committed outcome must carry a read-write set (the nonce write)")
			}
			if got := len(res.Event) > 0; got != tc.wantLogs {
				t.Errorf("logs present = %v, want %v", got, tc.wantLogs)
			}
		})
	}
}

// A revert carries its return data as the reason, as in execution.Endorse.
func TestBalancePrimingExecutor_RevertCarriesReason(t *testing.T) {
	ex := newTestExecutor(t, nil)

	res, err := ex.Execute(signedCreate(t, 0, codeRevertWithData))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	md := oneMetadata(t, res.Payload)
	reason := md.GetReason()
	if len(reason) != 32 || reason[31] != 0x2a {
		t.Errorf("reason = %x, want the 32-byte word ending in 2a", reason)
	}
}

// A transaction rejected before execution has no outcome to commit, so it is an error.
func TestBalancePrimingExecutor_RejectionIsAnError(t *testing.T) {
	ex := newTestExecutor(t, nil)

	if _, err := ex.Execute(signedCreate(t, 5, codeLogStop)); err == nil {
		t.Fatal("a nonce the ledger does not expect must be rejected")
	}
}

// Nonce priming makes any nonce pass the executor's nonce check.
func TestBalancePrimingExecutor_NoncePrimingAcceptsAnyNonce(t *testing.T) {
	ex := newTestExecutor(t, &BalancePrimingConfig{Enabled: true})
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	tx, err := types.SignTx(types.NewTransaction(5, common.HexToAddress("0xdead"), big.NewInt(0), 21_000, big.NewInt(0), nil),
		types.LatestSignerForChainID(big.NewInt(4011)), key)
	if err != nil {
		t.Fatal(err)
	}

	res, err := ex.Execute(tx)
	if err != nil {
		t.Fatalf("Execute with nonce priming: %v", err)
	}
	md := oneMetadata(t, res.Payload)
	if md.GetStatus() != endorsementpb.ExecutionStatus_EXECUTION_STATUS_SUCCESS {
		t.Errorf("status = %v, want success", md.GetStatus())
	}
}

// Code and balance reads are dropped from the read set, so replays do not conflict on them.
func TestBalancePrimingExecutor_DropsCodeAndBalanceReads(t *testing.T) {
	ex := newTestExecutor(t, nil)

	res, err := ex.Execute(signedCreate(t, 0, codeLogStop))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.RWS.Reads) == 0 {
		t.Fatal("expected the nonce read to remain")
	}
	for _, r := range res.RWS.Reads {
		if strings.HasSuffix(r.Key, ":code") || strings.HasSuffix(r.Key, ":bal") {
			t.Errorf("read %q should have been filtered out", r.Key)
		}
	}
}

// oneMetadata decodes the outcome of a batch of one from Payload.
func oneMetadata(t *testing.T, payload []byte) *endorsementpb.ExecutionMetadata {
	t.Helper()
	mds, err := fxcommon.UnmarshalBatchExecutionMetadata(payload)
	if err != nil || len(mds) != 1 {
		t.Fatalf("payload: %d entries, err %v; want a batch of one", len(mds), err)
	}
	return mds[0]
}
