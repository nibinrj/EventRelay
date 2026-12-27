package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

const (
	// KeySize is the required AES-256 key size in bytes.
	KeySize = 32
	// SecretPrefix is prepended to newly generated webhook signing secrets.
	SecretPrefix = "whsec_"
)

var (
	ErrInvalidKey         = errors.New("encryption key must be base64-encoded 32 bytes")
	ErrCiphertextTooShort = errors.New("ciphertext shorter than GCM nonce")
	ErrDecryptFailed      = errors.New("failed to decrypt ciphertext")
)

// Encryptor performs AES-256-GCM envelope encryption using a 32-byte key.
// Ciphertext layout is: nonce || ciphertext || tag.
type Encryptor struct {
	aead cipher.AEAD
}

// NewEncryptor decodes a base64-encoded 32-byte key and initializes AES-256-GCM.
func NewEncryptor(base64Key string) (*Encryptor, error) {
	key, err := base64.StdEncoding.DecodeString(base64Key)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	return NewEncryptorFromBytes(key)
}

// NewEncryptorFromBytes initializes AES-256-GCM from raw 32-byte key material.
func NewEncryptorFromBytes(key []byte) (*Encryptor, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("%w: got %d bytes", ErrInvalidKey, len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm aead: %w", err)
	}
	return &Encryptor{aead: aead}, nil
}

// Encrypt seals plaintext with a random GCM nonce and returns nonce || ciphertext || tag.
func (e *Encryptor) Encrypt(plaintext []byte) ([]byte, error) {
	nonce := make([]byte, e.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}
	// dst starts with nonce, Seal appends ciphertext || tag.
	return e.aead.Seal(nonce, nonce, plaintext, nil), nil
}

// EncryptString seals a UTF-8 string and returns nonce || ciphertext || tag.
func (e *Encryptor) EncryptString(plaintext string) ([]byte, error) {
	return e.Encrypt([]byte(plaintext))
}

// Decrypt opens a nonce || ciphertext || tag blob produced by Encrypt.
func (e *Encryptor) Decrypt(sealed []byte) ([]byte, error) {
	nonceSize := e.aead.NonceSize()
	if len(sealed) < nonceSize+e.aead.Overhead() {
		return nil, ErrCiphertextTooShort
	}
	nonce := sealed[:nonceSize]
	ciphertext := sealed[nonceSize:]
	plaintext, err := e.aead.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	return plaintext, nil
}

// DecryptString opens a sealed blob and returns it as a string.
func (e *Encryptor) DecryptString(sealed []byte) (string, error) {
	b, err := e.Decrypt(sealed)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// GenerateWebhookSecret returns a cryptographically random secret formatted as whsec_<hex>.
func GenerateWebhookSecret() (string, error) {
	buf := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", fmt.Errorf("generate webhook secret: %w", err)
	}
	return SecretPrefix + hex.EncodeToString(buf), nil
}

// GenerateKeyBase64 generates a random base64-encoded 32-byte AES-256 key.
func GenerateKeyBase64() (string, error) {
	buf := make([]byte, KeySize)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", fmt.Errorf("generate encryption key: %w", err)
	}
	return base64.StdEncoding.EncodeToString(buf), nil
}
