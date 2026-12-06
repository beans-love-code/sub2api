package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

type BaiduNetdiskConfigMigrator struct {
	repository BaiduNetdiskConfigMigrationRepository
	cipher     BaiduNetdiskCredentialCipher
	cfg        *config.Config
}

func NewBaiduNetdiskConfigMigrator(repository BaiduNetdiskConfigMigrationRepository, cipher BaiduNetdiskCredentialCipher, cfg *config.Config) *BaiduNetdiskConfigMigrator {
	return &BaiduNetdiskConfigMigrator{repository: repository, cipher: cipher, cfg: cfg}
}

// MigrateOnce imports legacy YAML values exactly once. The repository owns
// the transaction so account rows, shared settings, and the marker commit or
// roll back together. The legacy enabled flag is deliberately ignored.
func (m *BaiduNetdiskConfigMigrator) MigrateOnce(ctx context.Context) error {
	if m == nil || m.repository == nil || m.cipher == nil || m.cfg == nil {
		return errors.New("baidu netdisk config migrator is unavailable")
	}
	legacy := m.cfg.BaiduNetdisk
	appKey := strings.TrimSpace(legacy.ClientID)
	secretKey := strings.TrimSpace(legacy.ClientSecret)
	redirectURI := strings.TrimSpace(legacy.RedirectURI)
	if redirectURI == "" {
		redirectURI = BaiduNetdiskDefaultRedirectURI
	}
	accountConcurrency := legacy.AccountConcurrency
	if accountConcurrency == 0 {
		accountConcurrency = BaiduNetdiskDefaultUploadConcurrency
	}
	if accountConcurrency < 1 || accountConcurrency > 30 {
		return fmt.Errorf("legacy baidu netdisk account concurrency is invalid: %d", legacy.AccountConcurrency)
	}
	partSizeBytes := legacy.PartSizeBytes
	if partSizeBytes == 0 {
		partSizeBytes = BaiduNetdiskDefaultPartSizeBytes
	}
	if partSizeBytes != 4<<20 && partSizeBytes != 8<<20 && partSizeBytes != 16<<20 {
		return fmt.Errorf("legacy baidu netdisk part size is invalid: %d", legacy.PartSizeBytes)
	}
	compressionConcurrency := legacy.CompressionConcurrency
	if compressionConcurrency == 0 {
		compressionConcurrency = DefaultBaiduNetdiskCompressionConcurrency
	}
	bufferBudget := legacy.UploadBufferBudgetBytes
	if bufferBudget == 0 {
		bufferBudget = DefaultBaiduNetdiskUploadBufferBudget
	}
	archiveMax := legacy.LocalArchiveMaxBytes
	if archiveMax == 0 {
		archiveMax = DefaultBaiduNetdiskLocalArchiveMax
	}
	if (appKey == "") != (secretKey == "") {
		return errors.New("legacy baidu netdisk app key and secret key must be configured together")
	}
	secretCiphertext := ""
	if secretKey != "" {
		var err error
		secretCiphertext, err = m.cipher.Encrypt(secretKey)
		if err != nil {
			return fmt.Errorf("encrypt legacy baidu netdisk secret key: %w", err)
		}
	}
	return m.repository.MigrateLegacyConfig(ctx, BaiduNetdiskLegacyConfigMigrationInput{
		AppKey:                  appKey,
		SecretKeyCiphertext:     secretCiphertext,
		RedirectURI:             redirectURI,
		UploadConcurrency:       accountConcurrency,
		PartSizeBytes:           partSizeBytes,
		CompressionConcurrency:  compressionConcurrency,
		UploadBufferBudgetBytes: bufferBudget,
		LocalArchiveMaxBytes:    archiveMax,
	})
}
