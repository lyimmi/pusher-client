package pusher

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"golang.org/x/crypto/nacl/secretbox"
)

const nonceSize = 24

// keySize is the NaCl secretbox key length in bytes (256-bit). Pusher shared
// secrets are always 32 bytes.
const keySize = 32

// encryptedPayload is the wire format of an end-to-end encrypted event payload
// on a "private-encrypted-" channel. Both fields are standard base64.
//
//	{"nonce":"<base64 24 bytes>","ciphertext":"<base64>"}
type encryptedPayload struct {
	Nonce      string `json:"nonce"`
	Ciphertext string `json:"ciphertext"`
}

// DecryptPayload decrypts an encrypted-channel event payload using the channel
// shared secret and returns the plaintext (the original event data bytes).
//
// data is the raw Event.Data, which — like all Pusher data — may arrive as a
// JSON-encoded string wrapping the JSON object; the outer string is unwrapped
// first.
func DecryptPayload(sharedSecret []byte, data json.RawMessage) (json.RawMessage, error) {
	if len(sharedSecret) != keySize {
		return nil, fmt.Errorf("pusher: shared secret must be %d bytes, got %d", keySize, len(sharedSecret))
	}

	raw := data
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		raw = json.RawMessage(asString)
	}

	var p encryptedPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("pusher: invalid encrypted payload: %w", err)
	}

	nonce, err := base64.StdEncoding.DecodeString(p.Nonce)
	if err != nil {
		return nil, fmt.Errorf("pusher: invalid encrypted nonce: %w", err)
	}
	if len(nonce) != nonceSize {
		return nil, fmt.Errorf("pusher: nonce must be %d bytes, got %d", nonceSize, len(nonce))
	}
	ciphertext, err := base64.StdEncoding.DecodeString(p.Ciphertext)
	if err != nil {
		return nil, fmt.Errorf("pusher: invalid ciphertext: %w", err)
	}

	var nonceArr [nonceSize]byte
	copy(nonceArr[:], nonce)
	var key [keySize]byte
	copy(key[:], sharedSecret)

	plaintext, ok := secretbox.Open(nil, ciphertext, &nonceArr, &key)
	if !ok {
		return nil, ErrDecryptFailed
	}
	return json.RawMessage(plaintext), nil
}

// EncryptPayload encrypts plaintext with the channel shared secret and returns
// the marshalled {"nonce","ciphertext"} payload. It is primarily used by tests
// and tooling that need to produce encrypted-channel frames.
func EncryptPayload(sharedSecret []byte, plaintext []byte) (json.RawMessage, error) {
	if len(sharedSecret) != keySize {
		return nil, fmt.Errorf("pusher: shared secret must be %d bytes, got %d", keySize, len(sharedSecret))
	}

	var nonceArr [nonceSize]byte
	if _, err := rand.Read(nonceArr[:]); err != nil {
		return nil, err
	}
	var key [keySize]byte
	copy(key[:], sharedSecret)

	sealed := secretbox.Seal(nil, plaintext, &nonceArr, &key)
	return json.Marshal(encryptedPayload{
		Nonce:      base64.StdEncoding.EncodeToString(nonceArr[:]),
		Ciphertext: base64.StdEncoding.EncodeToString(sealed),
	})
}
