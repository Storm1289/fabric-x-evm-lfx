/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package primer

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	lc "github.com/hyperledger/fabric-x-evm/common"
	"github.com/hyperledger/fabric-x-evm/gateway/core"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/endorsement"
)

var (
	slotKey   = ethcommon.HexToHash("0x01")
	slotValue = ethcommon.HexToHash("0x2a")
)

// writeOf returns the value written to key, and whether there is such a write.
func writeOf(rws blocks.ReadWriteSet, key string) ([]byte, bool) {
	for _, w := range rws.Writes {
		if w.Key == key {
			return w.Value, true
		}
	}
	return nil, false
}

// SetAccount writes every field it is given: nonce, code, balance and storage.
func TestSetAccount_WritesEveryField(t *testing.T) {
	sp := newTestPrimer(t)
	nonce := uint64(5)
	code := []byte{0x60, 0x00}

	sp.SetAccount(primerTestAddr, &nonce, code, big.NewInt(7), map[ethcommon.Hash]ethcommon.Hash{slotKey: slotValue})
	rws := sp.Writes()

	if v, ok := writeOf(rws, lc.AccountKey(primerTestAddr, lc.FieldNonce)); !ok {
		t.Error("no nonce write")
	} else if got, err := lc.DecodeNonce(v); err != nil || got != nonce {
		t.Errorf("nonce = %d (%v), want %d", got, err, nonce)
	}
	if v, ok := writeOf(rws, lc.AccountKey(primerTestAddr, lc.FieldCode)); !ok || !bytes.Equal(v, code) {
		t.Errorf("code = %x (written %v), want %x", v, ok, code)
	}
	if got := balFromRWS(rws, primerTestAddr); got == nil || got.Cmp(big.NewInt(7)) != 0 {
		t.Errorf("balance = %v, want 7", got)
	}
	if v, ok := writeOf(rws, lc.StorageKey(primerTestAddr, slotKey)); !ok || lc.DecodeStorage(v) != slotValue {
		t.Errorf("storage = %x (written %v), want %s", v, ok, slotValue.Hex())
	}
}

// SetAccount creates the account, so a nil nonce leaves it at zero.
func TestSetAccount_NilNonceIsZero(t *testing.T) {
	sp := newTestPrimer(t)
	sp.SetNonce(primerTestAddr, 9)

	sp.SetAccount(primerTestAddr, nil, nil, big.NewInt(1), nil)

	v, ok := writeOf(sp.Writes(), lc.AccountKey(primerTestAddr, lc.FieldNonce))
	if !ok {
		t.Fatal("no nonce write")
	}
	if got, err := lc.DecodeNonce(v); err != nil || got != 0 {
		t.Errorf("nonce = %d (%v), want 0", got, err)
	}
}

// LoadFromJSON primes every account of a genesis-style alloc file.
func TestLoadFromJSON_PrimesAccounts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "alloc.json")
	alloc := `{"` + primerTestAddr.Hex() + `": {"balance": "0x64", "nonce": "0x3", "code": "0x6000", "storage": {"0x01": "0x2a"}}}`
	if err := os.WriteFile(path, []byte(alloc), 0o600); err != nil {
		t.Fatal(err)
	}
	sp := newTestPrimer(t)

	if _, err := sp.LoadFromJSON(path); err != nil {
		t.Fatalf("LoadFromJSON: %v", err)
	}
	rws := sp.Writes()

	if got := balFromRWS(rws, primerTestAddr); got == nil || got.Cmp(big.NewInt(100)) != 0 {
		t.Errorf("balance = %v, want 100", got)
	}
	if v, ok := writeOf(rws, lc.AccountKey(primerTestAddr, lc.FieldNonce)); !ok {
		t.Error("no nonce write")
	} else if got, _ := lc.DecodeNonce(v); got != 3 {
		t.Errorf("nonce = %d, want 3", got)
	}
	if v, ok := writeOf(rws, lc.AccountKey(primerTestAddr, lc.FieldCode)); !ok || !bytes.Equal(v, []byte{0x60, 0x00}) {
		t.Errorf("code = %x, want 6000", v)
	}
	if v, ok := writeOf(rws, lc.StorageKey(primerTestAddr, slotKey)); !ok || lc.DecodeStorage(v) != slotValue {
		t.Errorf("storage = %x, want %s", v, slotValue.Hex())
	}
}

// An empty path is a no-op; a missing or malformed file is an error.
func TestLoadFromJSON_Errors(t *testing.T) {
	sp := newTestPrimer(t)
	if _, err := sp.LoadFromJSON(""); err != nil {
		t.Errorf("empty path: %v, want no-op", err)
	}
	if len(sp.Writes().Writes) != 0 {
		t.Error("empty path must not write anything")
	}

	if _, err := sp.LoadFromJSON(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Error("expected an error for a missing file")
	}

	bad := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(bad, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := sp.LoadFromJSON(bad); err == nil {
		t.Error("expected an error for malformed JSON")
	}
}

// recordingSubmitter records what Commit submits and fails with err.
type recordingSubmitter struct {
	got []sdk.Endorsement
	err error
}

func (s *recordingSubmitter) Submit(_ context.Context, end sdk.Endorsement) error {
	s.got = append(s.got, end)
	return s.err
}

func (s *recordingSubmitter) Close() error { return nil }

// invocationBuilder records the invocation it endorses.
type invocationBuilder struct {
	inv endorsement.Invocation
	err error
}

func (b *invocationBuilder) Endorse(inv endorsement.Invocation, _ endorsement.ExecutionResult) (*peer.ProposalResponse, error) {
	b.inv = inv
	return &peer.ProposalResponse{}, b.err
}

func newCommitPrimer(t *testing.T, sub core.Submitter, builders ...endorsement.Builder) *StatePrimer {
	t.Helper()
	sp := newTestPrimer(t, builders...)
	gw, err := core.New(nil, nil, nil, 4011, 1, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	sp.gw, sp.submitter = gw, sub
	return sp
}

// Commit without waiting submits one endorsement, signed by every builder,
// whose argument is an Ethereum transaction for the gateway's chain.
func TestCommit_SubmitsDirectlyWithoutWait(t *testing.T) {
	sub := &recordingSubmitter{}
	b1, b2 := &invocationBuilder{}, &invocationBuilder{}
	sp := newCommitPrimer(t, sub, b1, b2)
	sp.SetBalance(primerTestAddr, big.NewInt(42))

	if err := sp.Commit(t.Context(), false); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if len(sub.got) != 1 {
		t.Fatalf("submitted %d endorsements, want 1", len(sub.got))
	}
	if n := len(sub.got[0].Responses); n != 2 {
		t.Errorf("endorsement has %d responses, want one per builder (2)", n)
	}
	if sub.got[0].Proposal == nil {
		t.Error("endorsement carries no proposal")
	}

	if len(b1.inv.Args) != 1 {
		t.Fatalf("invocation args = %d, want the single Ethereum transaction", len(b1.inv.Args))
	}
	var tx types.Transaction
	if err := tx.UnmarshalBinary(b1.inv.Args[0]); err != nil {
		t.Fatalf("argument is not an Ethereum transaction: %v", err)
	}
	if _, err := types.Sender(types.LatestSignerForChainID(big.NewInt(4011)), &tx); err != nil {
		t.Errorf("transaction is not signed for chain 4011: %v", err)
	}
	if b1.inv.NsVersion != 1 {
		t.Errorf("namespace version = %d, want 1 from %q", b1.inv.NsVersion, "1.0")
	}
}

// A submit or endorsement failure is returned by Commit.
func TestCommit_Errors(t *testing.T) {
	want := errors.New("boom")

	sp := newCommitPrimer(t, &recordingSubmitter{err: want}, &invocationBuilder{})
	if err := sp.Commit(t.Context(), false); !errors.Is(err, want) {
		t.Errorf("submit failure: err = %v, want %v", err, want)
	}

	sub := &recordingSubmitter{}
	sp = newCommitPrimer(t, sub, &invocationBuilder{err: want})
	if err := sp.Commit(t.Context(), false); !errors.Is(err, want) {
		t.Errorf("endorse failure: err = %v, want %v", err, want)
	}
	if len(sub.got) != 0 {
		t.Error("nothing must be submitted when an endorsement fails")
	}

	sp = newCommitPrimer(t, &recordingSubmitter{}, &invocationBuilder{})
	sp.nsVersion = "not-a-version"
	if err := sp.Commit(t.Context(), false); err == nil {
		t.Error("expected an error for an invalid namespace version")
	}
}
