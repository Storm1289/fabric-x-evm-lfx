/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package app

import (
	"bytes"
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

func TestGatewaySignerFromConfig_FullAndHash(t *testing.T) {
	dir := testMSPDir(t)
	id := common.IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "full"}
	full, err := GatewaySignerFromConfig(common.ProtocolFabricX, id)
	if err != nil {
		t.Fatalf("full: %v", err)
	}
	fullBytes, err := full.Serialize()
	if err != nil || len(fullBytes) == 0 {
		t.Fatalf("full serialize: %v len=%d", err, len(fullBytes))
	}

	id.Serialization = "hash"
	hashed, err := GatewaySignerFromConfig(common.ProtocolFabricX, id)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	hashBytes, err := hashed.Serialize()
	if err != nil || len(hashBytes) == 0 {
		t.Fatalf("hash serialize: %v len=%d", err, len(hashBytes))
	}
	if len(hashBytes) >= len(fullBytes) {
		t.Fatalf("hash creator should be smaller than full: hash=%d full=%d", len(hashBytes), len(fullBytes))
	}
}

// TestGatewaySignerFromConfig_DefaultsByProtocol guards the regression that
// broke the Fablo integration tests: with serialization unset, classic Fabric
// must get the full PEM certificate in the creator. A hashed creator is only
// resolvable through a Fabric-X MSP's known_certs; classic Fabric cannot
// deserialize it and rejects every envelope with FORBIDDEN.
func TestGatewaySignerFromConfig_DefaultsByProtocol(t *testing.T) {
	dir := testMSPDir(t)
	unset := common.IdentityConfig{MspID: "Org1MSP", MSPDir: dir}

	serialize := func(t *testing.T, protocol string, id common.IdentityConfig) []byte {
		t.Helper()
		s, err := GatewaySignerFromConfig(protocol, id)
		if err != nil {
			t.Fatalf("GatewaySignerFromConfig(%q, %+v): %v", protocol, id, err)
		}
		b, err := s.Serialize()
		if err != nil {
			t.Fatalf("serialize: %v", err)
		}
		return b
	}

	wantFull := serialize(t, common.ProtocolFabricX, common.IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "full"})
	wantHash := serialize(t, common.ProtocolFabricX, common.IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "hash"})

	if got := serialize(t, common.ProtocolFabric, unset); !bytes.Equal(got, wantFull) {
		t.Errorf("classic fabric default creator is not the full certificate (len=%d, want %d)", len(got), len(wantFull))
	}
	if got := serialize(t, common.ProtocolFabricX, unset); !bytes.Equal(got, wantHash) {
		t.Errorf("fabric-x default creator is not the certificate hash (len=%d, want %d)", len(got), len(wantHash))
	}
}

// TestGatewaySignerFromConfig_HashRejectedOnFabric keeps the misconfiguration
// a config error instead of an opaque FORBIDDEN at the orderer.
func TestGatewaySignerFromConfig_HashRejectedOnFabric(t *testing.T) {
	id := common.IdentityConfig{MspID: "Org1MSP", MSPDir: testMSPDir(t), Serialization: "hash"}
	_, err := GatewaySignerFromConfig(common.ProtocolFabric, id)
	if err == nil {
		t.Fatal("expected an error for hash serialization on classic fabric")
	}
	if !strings.Contains(err.Error(), "requires network.protocol") {
		t.Errorf("error %q does not explain the protocol requirement", err)
	}
}
