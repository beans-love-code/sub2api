package service

import (
	"context"
	"errors"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type baiduConfigMigrationRepo struct {
	inputs []BaiduNetdiskLegacyConfigMigrationInput
	err    error
}

func (r *baiduConfigMigrationRepo) MigrateLegacyConfig(_ context.Context, input BaiduNetdiskLegacyConfigMigrationInput) error {
	if r.err != nil {
		return r.err
	}
	r.inputs = append(r.inputs, input)
	return nil
}

type baiduConfigMigrationCipher struct {
	err error
}

func (c baiduConfigMigrationCipher) Encrypt(value string) (string, error) {
	if c.err != nil {
		return "", c.err
	}
	return "cipher:" + value, nil
}
func (baiduConfigMigrationCipher) Decrypt(string) (string, error) { return "", nil }

func TestBaiduNetdiskConfigMigratorEncryptsLegacySecretAndIgnoresEnabled(t *testing.T) {
	repo := &baiduConfigMigrationRepo{}
	cfg := &config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{
		Enabled:                 true,
		ClientID:                " legacy-app ",
		ClientSecret:            "legacy-secret",
		RedirectURI:             "oob",
		AccountConcurrency:      4,
		CompressionConcurrency:  2,
		UploadBufferBudgetBytes: 128 << 20,
		LocalArchiveMaxBytes:    4 << 30,
		PartSizeBytes:           8 << 20,
	}}
	migrator := NewBaiduNetdiskConfigMigrator(repo, baiduConfigMigrationCipher{}, cfg)

	require.NoError(t, migrator.MigrateOnce(context.Background()))
	require.Len(t, repo.inputs, 1)
	require.Equal(t, "legacy-app", repo.inputs[0].AppKey)
	require.Equal(t, "cipher:legacy-secret", repo.inputs[0].SecretKeyCiphertext)
	require.Equal(t, int64(8<<20), repo.inputs[0].PartSizeBytes)
	// The repository receives no legacy enabled value and must initialize the
	// database automatic-upload switch to false.
}

func TestBaiduNetdiskConfigMigratorDoesNotWriteWhenEncryptionFails(t *testing.T) {
	repo := &baiduConfigMigrationRepo{}
	cfg := &config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{
		ClientID:           "legacy-app",
		ClientSecret:       "legacy-secret",
		AccountConcurrency: 4,
		PartSizeBytes:      4 << 20,
	}}
	migrator := NewBaiduNetdiskConfigMigrator(repo, baiduConfigMigrationCipher{err: errors.New("cipher unavailable")}, cfg)

	err := migrator.MigrateOnce(context.Background())
	require.ErrorContains(t, err, "encrypt legacy")
	require.Empty(t, repo.inputs)
}

func TestBaiduNetdiskConfigMigratorRejectsPartialLegacyCredentials(t *testing.T) {
	repo := &baiduConfigMigrationRepo{}
	cfg := &config.Config{BaiduNetdisk: config.BaiduNetdiskConfig{
		ClientID:           "legacy-app",
		AccountConcurrency: 4,
		PartSizeBytes:      4 << 20,
	}}
	migrator := NewBaiduNetdiskConfigMigrator(repo, baiduConfigMigrationCipher{}, cfg)

	err := migrator.MigrateOnce(context.Background())
	require.ErrorContains(t, err, "configured together")
	require.Empty(t, repo.inputs)
}
