/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package integration

import (
	"testing"

	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/fabrictest"

	"github.com/hyperledger/fabric-x-evm/endorser/execution"
)

// twoNamespaceLocalHarnesses brings up two fabrictest-backed harnesses, one per
// namespace, sharing a single network — the mock-backend half of the
// namespace-isolation matrix.
//
// Sharing one network is what makes the test meaningful: both namespaces commit
// to the same ledger, so a block can carry transactions from both.
// fabrictest is namespace-agnostic and validates against its own world state,
// so one network serves both.
//
// netCfg controls block composition. The zero value cuts a block per
// transaction, which makes the mixed-block case unreachable; pass
// MaxTxPerBlock/BlockCutTime to batch.
//
// networkType is "fabric" or "fabric-x", selecting the classic nfab delivery
// synchronizer or hybridx respectively.
func twoNamespaceLocalHarnesses(
	t *testing.T,
	logger sdk.Logger,
	evmConfig execution.EVMConfig,
	networkType string,
	nsA, nsB string,
	netCfg fabrictest.Config,
) (*TestHarness, *TestHarness) {
	t.Helper()

	// Start the network before either harness, so both can join it.
	nw, err := fabrictest.Start(t.Context(), networkType, netCfg)
	if err != nil {
		t.Fatalf("fabrictest.Start: %v", err)
	}

	build := func(ns string) *TestHarness {
		// Only the namespace is overridden. Each newLocalHarness call takes its
		// own t.TempDir(), so the gateway and endorser databases are already
		// distinct files — no shared-cache collision of the kind the committed
		// YAML configs would have.
		th, _, err := newLocalHarness(t, logger, evmConfig, "", networkType,
			map[string]any{"Network.Namespace": ns},
			defaultEndorserFactory,
			localHarnessOpts{Network: nw},
		)
		if err != nil {
			t.Fatalf("ns=%s: harness: %v", ns, err)
		}
		t.Cleanup(func() { _ = th.Stop() })

		if len(th.DBs) != 1 {
			t.Fatalf("ns=%s: want 1 endorser KVS, got %d", ns, len(th.DBs))
		}
		return th
	}

	return build(nsA), build(nsB)
}
