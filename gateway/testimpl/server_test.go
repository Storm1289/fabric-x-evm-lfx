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

	"github.com/ethereum/go-ethereum/rpc"
	estorage "github.com/hyperledger/fabric-x-evm/endorser/storage"
	"github.com/hyperledger/fabric-x-evm/gateway/api"
	"github.com/hyperledger/fabric-x-evm/gateway/testimpl/primer"
)

// stubSigner is enough identity to build the state primer; nothing verifies it.
type stubSigner struct{}

func (stubSigner) Sign([]byte) ([]byte, error) { return []byte("sig"), nil }
func (stubSigner) Serialize() ([]byte, error)  { return []byte("creator"), nil }

func newServerPrimer(t *testing.T) *primer.StatePrimer {
	t.Helper()
	sp, err := primer.NewStatePrimer(nil, nil, estorage.NewLightKVS(8), "basic", stubSigner{}, nil, "mychannel", "1.0", true)
	if err != nil {
		t.Fatalf("NewStatePrimer: %v", err)
	}
	return sp
}

func newServer(b api.Backend, sp *primer.StatePrimer) (*rpc.Server, error) {
	var hardhat *HardhatAPI
	if sp != nil {
		hardhat = NewHardhatAPI(sp, b, &fakeCutter{})
	}
	return NewTestServer(b, nil, nil, &mockRevertibleKVS{}, &mockRevertibleStore{}, &fakePool{}, &recordingNonces{}, hardhat, nil, &fakeCutter{})
}

// chainIDErrBackend fails the chain id lookup the net API needs.
type chainIDErrBackend struct{ mockBackend }

func (chainIDErrBackend) ChainID(context.Context) (*big.Int, error) {
	return nil, errors.New("no chain id")
}

// The server registers every namespace the Hardhat tooling calls.
func TestNewTestServer_RegistersNamespaces(t *testing.T) {
	srv, err := newServer(&mockBackend{}, newServerPrimer(t))
	if err != nil {
		t.Fatalf("NewTestServer: %v", err)
	}
	t.Cleanup(srv.Stop)
	client := rpc.DialInProc(srv)
	t.Cleanup(client.Close)

	modules, err := client.SupportedModules()
	if err != nil {
		t.Fatalf("rpc_modules: %v", err)
	}
	for _, ns := range []string{"eth", "net", "web3", "hardhat", "evm", "personal"} {
		if _, ok := modules[ns]; !ok {
			t.Errorf("namespace %q not registered; have %v", ns, modules)
		}
	}

	var version string
	if err := client.Call(&version, "web3_clientVersion"); err != nil {
		t.Fatalf("web3_clientVersion: %v", err)
	}
	if version != "HardhatNetwork/fabric-evm/0.1.0" {
		t.Errorf("web3_clientVersion = %q, want the Hardhat-compatible version", version)
	}

	var netVersion string
	if err := client.Call(&netVersion, "net_version"); err != nil {
		t.Fatalf("net_version: %v", err)
	}
	if netVersion != "4011" {
		t.Errorf("net_version = %q, want the backend's chain id 4011", netVersion)
	}
}

// The server cannot start without a Hardhat API or a chain id.
func TestNewTestServer_Errors(t *testing.T) {
	if _, err := newServer(&mockBackend{}, nil); err == nil {
		t.Error("expected an error without a Hardhat API")
	}
	if _, err := newServer(&chainIDErrBackend{}, newServerPrimer(t)); err == nil {
		t.Error("expected an error when the chain id lookup fails")
	}
}
