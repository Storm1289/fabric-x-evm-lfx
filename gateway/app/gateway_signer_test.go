/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package app

import (
	"strings"
	"testing"

	"github.com/hyperledger/fabric-x-evm/common"
)

func TestGatewaySignerFromConfig_UnsetReturnsNil(t *testing.T) {
	s, err := GatewaySignerFromConfig(common.ProtocolFabricX, common.IdentityConfig{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s != nil {
		t.Fatal("expected nil signer when identity is unset")
	}
}

// Mode handling is covered by common.SignerFromConfig's tests; here only the
// gateway's own behaviour: errors name the config block it came from.
func TestGatewaySignerFromConfig_ErrorNamesConfigBlock(t *testing.T) {
	id := common.IdentityConfig{MspID: "Org1MSP", MSPDir: testMSPDir(t), Serialization: "hash"}
	_, err := GatewaySignerFromConfig(common.ProtocolFabric, id)
	if err == nil {
		t.Fatal("expected an error for hash serialization on classic fabric")
	}
	if !strings.HasPrefix(err.Error(), "gateway.identity:") {
		t.Errorf("error %q does not name gateway.identity", err)
	}
}
