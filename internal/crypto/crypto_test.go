package crypto

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
)

func TestEncryptDecryptRoundTrip(t *testing.T) {
	key, err := GenerateKeyBase64()
	if err != nil {
		t.Fatalf("GenerateKeyBase64: %v", err)
	}
	enc, err := NewEncryptor(key)
	if err != nil {
		t.Fatalf("NewEncryptor: %v", err)
	}

	plaintext := "whsec_super_secret_signing_key_12345"
	blob1, err := enc.EncryptString(plaintext)
	if err != nil {
		t.Fatalf("EncryptString #1: %v", err)
	}
	blob2, err := enc.EncryptString(plaintext)
	if err != nil {
		t.Fatalf("EncryptString #2: %v", err)
	}
	// Random nonce ensures distinct ciphertexts for identical plaintext.
	if bytes.Equal(blob1, blob2) {
		t.Fatalf("expected distinct ciphertexts due to random nonce")
	}

	got, err := enc.DecryptString(blob1)
	if err != nil {
		t.Fatalf("DecryptString: %v", err)
	}
	if got != plaintext {
		t.Fatalf("DecryptString got %q, want %q", got, plaintext)
	}
}

func TestDecryptRejectsTamperedAndShortCiphertext(t *testing.T) {
	key, err := GenerateKeyBase64()
	if err != nil {
		t.Fatalf("GenerateKeyBase64: %v", err)
	}
	enc, err := NewEncryptor(key)
	if err != nil {
		t.Fatalf("NewEncryptor: %v", err)
	}

	if _, err := enc.Decrypt([]byte("short")); err == nil {
		t.Fatalf("expected error for short ciphertext")
	}

	sealed, err := enc.Encrypt([]byte("payload"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	sealed[len(sealed)-1] ^= 0xff
	if _, err := enc.Decrypt(sealed); err == nil {
		t.Fatalf("expected error for tampered ciphertext")
	}
}

func TestDecryptWithWrongKeyFails(t *testing.T) {
	k1, _ := GenerateKeyBase64()
	k2, _ := GenerateKeyBase64()
	e1, _ := NewEncryptor(k1)
	e2, _ := NewEncryptor(k2)

	sealed, err := e1.EncryptString("secret")
	if err != nil {
		t.Fatalf("EncryptString: %v", err)
	}
	if _, err := e2.DecryptString(sealed); err == nil {
		t.Fatalf("expected decrypt with wrong key to fail")
	}
}

func TestInvalidKeyLengths(t *testing.T) {
	shortKey := base64.StdEncoding.EncodeToString([]byte("too-short"))
	if _, err := NewEncryptor(shortKey); err == nil {
		t.Fatalf("expected error for 9-byte key")
	}
	if _, err := NewEncryptor("not-valid-base64!!!"); err == nil {
		t.Fatalf("expected error for invalid base64")
	}
}

func TestGenerateWebhookSecretFormat(t *testing.T) {
	s1, err := GenerateWebhookSecret()
	if err != nil {
		t.Fatalf("GenerateWebhookSecret: %v", err)
	}
	s2, err := GenerateWebhookSecret()
	if err != nil {
		t.Fatalf("GenerateWebhookSecret: %v", err)
	}
	if !strings.HasPrefix(s1, SecretPrefix) {
		t.Fatalf("secret %q missing prefix %q", s1, SecretPrefix)
	}
	if len(s1) != len(SecretPrefix)+64 {
		t.Fatalf("secret length got %d, want %d", len(s1), len(SecretPrefix)+64)
	}
	if s1 == s2 {
		t.Fatalf("expected unique secrets")
	}
}
