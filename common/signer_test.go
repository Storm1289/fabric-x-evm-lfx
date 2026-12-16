/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package common

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testMSP writes a throwaway key and self-signed certificate in MSP layout,
// which is all identity.SignerFromMSP reads. It returns the dir and the cert DER.
func testMSP(t *testing.T) (string, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(time.Hour),
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	for name, block := range map[string]*pem.Block{
		"signcerts/cert.pem": {Type: "CERTIFICATE", Bytes: certDER},
		"keystore/priv_sk":   {Type: "PRIVATE KEY", Bytes: keyDER},
	} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir, certDER
}

func serializeFromConfig(t *testing.T, protocol string, id IdentityConfig) []byte {
	t.Helper()
	s, err := SignerFromConfig(protocol, id)
	if err != nil {
		t.Fatalf("SignerFromConfig(%q, %+v): %v", protocol, id, err)
	}
	b, err := s.Serialize()
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	return b
}

func TestSignerFromConfig_Modes(t *testing.T) {
	dir, certDER := testMSP(t)
	// The identifier the committer looks up in known_certs.
	sum := sha256.Sum256(certDER)
	hash := hex.EncodeToString(sum[:])
	full := serializeFromConfig(t, ProtocolFabricX, IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "full"})
	hashed := serializeFromConfig(t, ProtocolFabricX, IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "hash"})

	if !bytes.Contains(full, []byte("BEGIN CERTIFICATE")) {
		t.Error("full creator does not embed the PEM certificate")
	}
	if bytes.Contains(hashed, []byte("BEGIN CERTIFICATE")) {
		t.Error("hash creator embeds the PEM certificate")
	}
	if !bytes.Contains(hashed, []byte(hash)) {
		t.Errorf("hash creator does not carry the certificate hash %s", hash)
	}
	if len(hashed) >= len(full) {
		t.Errorf("hash creator should be smaller than full: hash=%d full=%d", len(hashed), len(full))
	}
}

// With serialization unset, classic Fabric must get the full certificate (its
// MSP cannot resolve a hash) and Fabric-X the hash.
func TestSignerFromConfig_DefaultsByProtocol(t *testing.T) {
	dir, _ := testMSP(t)
	unset := IdentityConfig{MspID: "Org1MSP", MSPDir: dir}
	wantFull := serializeFromConfig(t, ProtocolFabricX, IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "full"})
	wantHash := serializeFromConfig(t, ProtocolFabricX, IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "hash"})

	if got := serializeFromConfig(t, ProtocolFabric, unset); !bytes.Equal(got, wantFull) {
		t.Errorf("classic fabric default is not the full certificate (len=%d, want %d)", len(got), len(wantFull))
	}
	if got := serializeFromConfig(t, ProtocolFabricX, unset); !bytes.Equal(got, wantHash) {
		t.Errorf("fabric-x default is not the certificate hash (len=%d, want %d)", len(got), len(wantHash))
	}
	if got := serializeFromConfig(t, "", unset); !bytes.Equal(got, wantHash) {
		t.Errorf("empty protocol (fabric-x) default is not the certificate hash")
	}
}

func TestSignerFromConfig_Errors(t *testing.T) {
	dir, _ := testMSP(t)
	for _, tc := range []struct {
		name     string
		protocol string
		id       IdentityConfig
		want     string
	}{
		{"hash on classic fabric", ProtocolFabric, IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "hash"}, "requires network.protocol"},
		{"unknown mode", ProtocolFabricX, IdentityConfig{MspID: "Org1MSP", MSPDir: dir, Serialization: "short"}, "invalid"},
		{"missing msp dir", ProtocolFabricX, IdentityConfig{MspID: "Org1MSP", MSPDir: "/no/such/dir"}, "load signer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := SignerFromConfig(tc.protocol, tc.id)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}
