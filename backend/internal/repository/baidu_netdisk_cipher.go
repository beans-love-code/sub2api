package repository

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

const baiduNetdiskCipherVersion = "v1"

var baiduNetdiskCipherDomain = []byte("sub2api/baidu-netdisk/v1")

// BaiduNetdiskCipher encrypts OAuth credentials with a key derived from the
// manually configured TOTP master key and a domain-specific label. This keeps
// the netdisk credential domain isolated from other AES-GCM payloads.
type BaiduNetdiskCipher struct {
	aead cipher.AEAD
}

type unavailableBaiduNetdiskCipher struct{ err error }

// NewBaiduNetdiskCipher constructs the domain-separated credential cipher.
// The master key must be explicitly configured; an auto-generated TOTP key is
// intentionally rejected because it would make persisted credentials
// undecryptable after a restart.
func NewBaiduNetdiskCipher(cfg *config.Config) (*BaiduNetdiskCipher, error) {
	if cfg == nil {
		return nil, errors.New("baidu netdisk cipher requires config")
	}
	if !cfg.Totp.EncryptionKeyConfigured {
		return nil, errors.New("baidu netdisk cipher requires a manually configured totp encryption key")
	}
	return NewBaiduNetdiskCipherFromKey(cfg.Totp.EncryptionKey)
}

// NewBaiduNetdiskCipherFromKey is useful for composition roots and isolated
// tests that already validated the source configuration.
func NewBaiduNetdiskCipherFromKey(masterKeyHex string) (*BaiduNetdiskCipher, error) {
	masterKey, err := hex.DecodeString(strings.TrimSpace(masterKeyHex))
	if err != nil {
		return nil, fmt.Errorf("decode totp encryption key: %w", err)
	}
	if len(masterKey) != 32 {
		return nil, fmt.Errorf("totp encryption key must be 32 bytes, got %d", len(masterKey))
	}
	derived := sha256.Sum256(append(append([]byte(nil), baiduNetdiskCipherDomain...), masterKey...))
	block, err := aes.NewCipher(derived[:])
	if err != nil {
		return nil, fmt.Errorf("create baidu netdisk cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create baidu netdisk gcm: %w", err)
	}
	return &BaiduNetdiskCipher{aead: aead}, nil
}

// ProvideBaiduNetdiskCipher exposes the narrow service-facing interface to
// Wire without leaking the concrete encryptor into business code.
func ProvideBaiduNetdiskCipher(cfg *config.Config) (service.BaiduNetdiskCredentialCipher, error) {
	if cfg == nil {
		return unavailableBaiduNetdiskCipher{err: errors.New("baidu netdisk cipher requires config")}, nil
	}
	cipher, err := NewBaiduNetdiskCipher(cfg)
	if err != nil {
		// Runtime activation is controlled by the database configuration flow.
		// Keep startup available when the optional encryption key has not yet
		// been configured; writes will return this explicit error instead.
		return unavailableBaiduNetdiskCipher{err: err}, nil
	}
	return cipher, nil
}

func (c unavailableBaiduNetdiskCipher) Encrypt(string) (string, error) {
	if c.err != nil {
		return "", c.err
	}
	return "", errors.New("baidu netdisk cipher is unavailable")
}

func (c unavailableBaiduNetdiskCipher) Decrypt(string) (string, error) {
	if c.err != nil {
		return "", c.err
	}
	return "", errors.New("baidu netdisk cipher is unavailable")
}

// Encrypt returns a versioned base64url payload containing nonce and GCM data.
func (c *BaiduNetdiskCipher) Encrypt(plaintext string) (string, error) {
	if c == nil || c.aead == nil {
		return "", errors.New("baidu netdisk cipher is not initialized")
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generate baidu netdisk cipher nonce: %w", err)
	}
	ciphertext := c.aead.Seal(nil, nonce, []byte(plaintext), baiduNetdiskCipherDomain)
	payload := append(nonce, ciphertext...)
	return baiduNetdiskCipherVersion + ":" + base64.RawURLEncoding.EncodeToString(payload), nil
}

// Decrypt authenticates and decrypts a versioned credential payload.
func (c *BaiduNetdiskCipher) Decrypt(encoded string) (string, error) {
	if c == nil || c.aead == nil {
		return "", errors.New("baidu netdisk cipher is not initialized")
	}
	version, payload, ok := strings.Cut(strings.TrimSpace(encoded), ":")
	if !ok || version != baiduNetdiskCipherVersion || payload == "" {
		return "", errors.New("invalid baidu netdisk ciphertext version")
	}
	data, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return "", fmt.Errorf("decode baidu netdisk ciphertext: %w", err)
	}
	if base64.RawURLEncoding.EncodeToString(data) != payload {
		return "", errors.New("invalid baidu netdisk ciphertext encoding")
	}
	if len(data) < c.aead.NonceSize() {
		return "", errors.New("baidu netdisk ciphertext is too short")
	}
	nonce, ciphertext := data[:c.aead.NonceSize()], data[c.aead.NonceSize():]
	plaintext, err := c.aead.Open(nil, nonce, ciphertext, baiduNetdiskCipherDomain)
	if err != nil {
		return "", fmt.Errorf("decrypt baidu netdisk ciphertext: %w", err)
	}
	return string(plaintext), nil
}
