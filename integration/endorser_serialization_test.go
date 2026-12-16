/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package integration

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hyperledger/fabric-x-evm/integration/contracts"
	"github.com/hyperledger/fabric-x-sdk/blocks"
)

const org1 = "../testdata/crypto/peerOrganizations/org1.example.com/"

// testEndorserSerialization runs greeter with each endorser key algorithm and
// serialization. ecdsa/hash is the fabx.yaml default, so every other test covers it.
func testEndorserSerialization(t *testing.T) {
	const (
		ecdsaMSP = org1 + "peers/endorser.org1.example.com/msp"
		mldsaMSP = org1 + "peers/endorser-mldsa.org1.example.com/msp"
	)
	for _, tc := range []struct{ name, msp, mode string }{
		{"ecdsa/full", ecdsaMSP, "full"},
		{"mldsa65/hash", mldsaMSP, "hash"},
		{"mldsa65/full", mldsaMSP, "full"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			th := newSerializationHarness(t, map[string]any{
				"Endorser.Identity.MSPDir":        tc.msp,
				"Endorser.Identity.Serialization": tc.mode,
			})
			testGreeter(t, th)
		})
	}

	// Without this, the hash rows would still pass if hash silently became full.
	t.Run("unknown_cert/hash_rejected", func(t *testing.T) {
		th := newSerializationHarness(t, map[string]any{
			"Endorser.Identity.MSPDir":        unknownOrg1MSP(t),
			"Endorser.Identity.Serialization": "hash",
		})
		testDeployRejected(t, th)
	})
}

func newSerializationHarness(t *testing.T, overrides map[string]any) *TestHarness {
	t.Helper()
	th, err := newFileConfigHarness(t, TestLogger{T: t}, evmConfig(""), "", "fabx.yaml", overrides)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { th.Stop() })
	return th
}

// testDeployRejected submits a deploy and expects the committer to reject it.
func testDeployRejected(t *testing.T, th *TestHarness) {
	rejections := captureRejections(t)
	gw := th.Gateways[0]

	eth, err := NewEthClient(contracts.HelloMetaData, th.ethChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	tx, _, err := eth.txForDeploy(t.Context(), gw)
	if err != nil {
		t.Fatal(err)
	}
	ec, err := NewNativeEthClient(gw)
	if err != nil {
		t.Fatal(err)
	}
	if err := ec.SendTransaction(t.Context(), tx); err != nil {
		t.Fatal(err)
	}

	stored, resolved := waitForResolvedTx(t, gw, tx.Hash(), 30*time.Second)
	if !resolved {
		t.Fatalf("tx %s still pending after 30s", tx.Hash().Hex())
	}
	if stored != nil {
		t.Fatalf("tx %s was stored with status %s, want it rejected", tx.Hash().Hex(), stored.FabricTxStatus)
	}
	line, ok := rejections.forTx(tx.Hash().Hex())
	if !ok {
		t.Fatalf("tx %s logged no [REJECTED] line, so it never reached the committer", tx.Hash().Hex())
	}
	// Fabric-X reports an unresolvable endorser identity as a signature error.
	if want := "status=" + blocks.StatusInvalidSignature.String(); !strings.Contains(line, want) {
		t.Fatalf("tx %s rejected for another reason: want %q, got\n  %s", tx.Hash().Hex(), want, line)
	}
}

// unknownOrg1MSP writes an MSP with a certificate issued by the Org1 CA that is
// not in Org1's knowncerts.
func unknownOrg1MSP(t *testing.T) string {
	t.Helper()
	caCert, caKey := loadOrg1CA(t)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "unknown.org1.example.com", OrganizationalUnit: []string{"peer"}},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	for _, sub := range []string{"signcerts", "keystore"} {
		if err := os.Mkdir(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writePEM(t, filepath.Join(dir, "signcerts", "cert.pem"), "CERTIFICATE", certDER)
	writePEM(t, filepath.Join(dir, "keystore", "priv_sk"), "PRIVATE KEY", keyDER)
	return dir
}

func loadOrg1CA(t *testing.T) (*x509.Certificate, any) {
	t.Helper()
	certDER := readPEM(t, org1+"ca/ca.org1.example.com-cert.pem")
	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.ParsePKCS8PrivateKey(readPEM(t, org1+"ca/priv_sk"))
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func readPEM(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		t.Fatalf("%s: no PEM block", path)
	}
	return block.Bytes
}
