/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: LGPL-3.0-or-later
*/

package common

import (
	"fmt"

	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/identity"
)

// SignerFromConfig loads the MSP signer described by id and applies its
// serialization mode: with "hash" the signer's Serialize emits the hex SHA-256
// of the certificate DER instead of the full PEM certificate. protocol selects
// the default mode; see IdentityConfig.SerializationMode.
func SignerFromConfig(protocol string, id IdentityConfig) (sdk.Signer, error) {
	mode, err := id.SerializationMode(protocol)
	if err != nil {
		return nil, err
	}
	s, err := identity.SignerFromMSP(id.MSPDir, id.MspID)
	if err != nil {
		return nil, fmt.Errorf("load signer: %w", err)
	}
	if mode == IdentitySerializationHash {
		s, err = s.WithCertificateHash()
		if err != nil {
			return nil, fmt.Errorf("hash serialization: %w", err)
		}
	}
	return s, nil
}
