/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package api

import (
	"encoding/json"
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/hyperledger/fabric-x-evm/gateway/domain"
)

func TestNilBlockNum(t *testing.T) {
	nonce := uint64(0)
	to := common.HexToAddress("0xcafe")
	value := big.NewInt(1e18)
	gasLimit := uint64(21000)
	maxFeePerGas := big.NewInt(20000000000)
	maxPriorityFeePerGas := big.NewInt(2000000000)
	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID:   big.NewInt(1),
		Nonce:     nonce,
		GasFeeCap: maxFeePerGas,
		GasTipCap: maxPriorityFeePerGas,
		Gas:       gasLimit,
		To:        &to,
		Value:     value,
		Data:      nil,
	})

	privateKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("HexToECDSA failed: %s", err)
	}

	rawTx, err := tx.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary failed: %s", err)
	}

	fromAddress := crypto.PubkeyToAddress(privateKey.PublicKey)

	r := receipt(&domain.Transaction{
		TxHash:      tx.Hash().Bytes(),
		BlockHash:   nil, // nil signals pending to API layer
		BlockNumber: 0,   // 0 signals pending to API layer
		TxIndex:     0,   // Value doesn't matter - API layer checks BlockNumber==0 for pending
		RawTx:       rawTx,
		FromAddress: fromAddress.Bytes(),
		ToAddress:   to.Bytes(),
	})

	if r != nil {
		t.Fatalf("Expected nil receipt, got %v", r)
	}
}

func rawTxOfType(t *testing.T, txType uint8) []byte {
	t.Helper()

	to := common.HexToAddress("0xcafe")

	var inner types.TxData
	switch txType {
	case types.LegacyTxType:
		inner = &types.LegacyTx{Nonce: 0, GasPrice: big.NewInt(1), Gas: 21000, To: &to, Value: big.NewInt(1)}
	case types.DynamicFeeTxType:
		inner = &types.DynamicFeeTx{ChainID: big.NewInt(1), Nonce: 0, GasFeeCap: big.NewInt(1),
			GasTipCap: big.NewInt(1), Gas: 21000, To: &to, Value: big.NewInt(1)}
	default:
		t.Fatalf("unsupported tx type %d", txType)
		return nil
	}

	raw, err := types.NewTx(inner).MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary failed: %s", err)
	}
	return raw
}

func TestReceiptAlwaysCarriesType(t *testing.T) {
	for _, tc := range []struct {
		name   string
		txType uint8
		want   string
	}{
		{"legacy", types.LegacyTxType, "0x0"},
		{"dynamic fee", types.DynamicFeeTxType, "0x2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := receipt(&domain.Transaction{
				TxHash:      common.HexToHash("0xdead").Bytes(),
				BlockHash:   common.HexToHash("0xbeef").Bytes(),
				BlockNumber: 1,
				RawTx:       rawTxOfType(t, tc.txType),
				FromAddress: common.HexToAddress("0x1").Bytes(),
				ToAddress:   common.HexToAddress("0xcafe").Bytes(),
			})
			if r == nil {
				t.Fatal("receipt() returned nil")
			}

			encoded, err := json.Marshal(r)
			if err != nil {
				t.Fatalf("MarshalJSON failed: %s", err)
			}

			var m map[string]any
			if err := json.Unmarshal(encoded, &m); err != nil {
				t.Fatalf("Unmarshal failed: %s", err)
			}

			got, ok := m["type"]
			if !ok {
				t.Fatalf("receipt has no \"type\" field: %s", encoded)
			}
			if got != tc.want {
				t.Errorf("type = %v, want %s", got, tc.want)
			}
		})
	}
}
