package repository

import (
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskCipherDerivesStableDomainKey(t *testing.T) {
	key := strings.Repeat("42", 32)
	cipherA, err := NewBaiduNetdiskCipher(&config.Config{Totp: config.TotpConfig{
		EncryptionKey:           key,
		EncryptionKeyConfigured: true,
	}})
	require.NoError(t, err)
	cipherB, err := NewBaiduNetdiskCipher(&config.Config{Totp: config.TotpConfig{
		EncryptionKey:           key,
		EncryptionKeyConfigured: true,
	}})
	require.NoError(t, err)

	first, err := cipherA.Encrypt("token")
	require.NoError(t, err)
	second, err := cipherB.Encrypt("token")
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	require.Equal(t, "token", mustBaiduNetdiskDecrypt(t, cipherB, first))
}

func TestBaiduNetdiskCipherRoundTripAndRandomNonce(t *testing.T) {
	cipher, err := NewBaiduNetdiskCipher(&config.Config{Totp: config.TotpConfig{
		EncryptionKey:           strings.Repeat("ab", 32),
		EncryptionKeyConfigured: true,
	}})
	require.NoError(t, err)

	first, err := cipher.Encrypt("same plaintext")
	require.NoError(t, err)
	second, err := cipher.Encrypt("same plaintext")
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	require.Equal(t, "same plaintext", mustBaiduNetdiskDecrypt(t, cipher, first))
}

func TestBaiduNetdiskCipherRejectsMissingManualEncryptionKey(t *testing.T) {
	_, err := NewBaiduNetdiskCipher(&config.Config{Totp: config.TotpConfig{
		EncryptionKey: strings.Repeat("ab", 32),
	}})
	require.ErrorContains(t, err, "manually configured")
}

func TestProvideBaiduNetdiskCipherIsLazyUntilDatabaseAccountNeedsEncryption(t *testing.T) {
	cipher, err := ProvideBaiduNetdiskCipher(&config.Config{})
	require.NoError(t, err)
	_, err = cipher.Encrypt("token")
	require.ErrorContains(t, err, "manually configured")
}

func TestBaiduNetdiskCipherRejectsWrongKeyAndTampering(t *testing.T) {
	first, err := NewBaiduNetdiskCipher(&config.Config{Totp: config.TotpConfig{
		EncryptionKey:           strings.Repeat("ab", 32),
		EncryptionKeyConfigured: true,
	}})
	require.NoError(t, err)
	second, err := NewBaiduNetdiskCipher(&config.Config{Totp: config.TotpConfig{
		EncryptionKey:           strings.Repeat("cd", 32),
		EncryptionKeyConfigured: true,
	}})
	require.NoError(t, err)

	ciphertext, err := first.Encrypt("secret")
	require.NoError(t, err)
	_, err = second.Decrypt(ciphertext)
	require.Error(t, err)

	replacement := "A"
	if ciphertext[len(ciphertext)-1] == 'A' {
		replacement = "B"
	}
	tampered := ciphertext[:len(ciphertext)-1] + replacement
	_, err = first.Decrypt(tampered)
	require.Error(t, err)
}

func mustBaiduNetdiskDecrypt(t *testing.T, cipher *BaiduNetdiskCipher, ciphertext string) string {
	t.Helper()
	plaintext, err := cipher.Decrypt(ciphertext)
	require.NoError(t, err)
	return plaintext
}
