package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type baiduRuntimeSettingRepo struct {
	values    map[string]string
	setCalls  int
	setValues map[string]string
	err       error
}

func (r *baiduRuntimeSettingRepo) Get(context.Context, string) (*Setting, error) {
	return nil, errors.New("unused")
}
func (r *baiduRuntimeSettingRepo) GetValue(context.Context, string) (string, error) {
	return "", errors.New("unused")
}
func (r *baiduRuntimeSettingRepo) Set(context.Context, string, string) error {
	return errors.New("unused")
}
func (r *baiduRuntimeSettingRepo) GetMultiple(_ context.Context, keys []string) (map[string]string, error) {
	if r.err != nil {
		return nil, r.err
	}
	result := make(map[string]string)
	for _, key := range keys {
		if value, ok := r.values[key]; ok {
			result[key] = value
		}
	}
	return result, nil
}
func (r *baiduRuntimeSettingRepo) SetMultiple(_ context.Context, values map[string]string) error {
	if r.err != nil {
		return r.err
	}
	r.setCalls++
	r.setValues = map[string]string{}
	for key, value := range values {
		r.values[key] = value
		r.setValues[key] = value
	}
	return nil
}
func (r *baiduRuntimeSettingRepo) GetAll(context.Context) (map[string]string, error) {
	return nil, errors.New("unused")
}
func (r *baiduRuntimeSettingRepo) Delete(context.Context, string) error { return errors.New("unused") }

func TestBaiduNetdiskRuntimeSettingsDefaultsAndFixedInterval(t *testing.T) {
	repo := &baiduRuntimeSettingRepo{values: map[string]string{}}
	svc := NewBaiduNetdiskRuntimeSettingsService(repo)

	settings, err := svc.Snapshot(context.Background())
	require.NoError(t, err)
	require.False(t, settings.AutoUploadEnabled)
	require.Equal(t, DefaultBaiduNetdiskCompressionConcurrency, settings.CompressionConcurrency)
	require.Equal(t, DefaultBaiduNetdiskUploadBufferBudget, settings.UploadBufferBudgetBytes)
	require.Equal(t, DefaultBaiduNetdiskLocalArchiveMax, settings.LocalArchiveMaxBytes)
	require.Equal(t, DefaultBaiduNetdiskCheckIntervalSeconds, settings.CheckIntervalSeconds)
}

func TestBaiduNetdiskRuntimeSettingsUpdateMergesAndNotifiesOnce(t *testing.T) {
	repo := &baiduRuntimeSettingRepo{values: map[string]string{}}
	svc := NewBaiduNetdiskRuntimeSettingsService(repo)
	var observed []BaiduNetdiskRuntimeSettings
	svc.SetObserver(func(settings BaiduNetdiskRuntimeSettings) { observed = append(observed, settings) })
	enabled := true
	concurrency := 3

	settings, err := svc.Update(context.Background(), BaiduNetdiskRuntimeSettingsUpdate{AutoUploadEnabled: &enabled, CompressionConcurrency: &concurrency})
	require.NoError(t, err)
	require.True(t, settings.AutoUploadEnabled)
	require.Equal(t, 3, settings.CompressionConcurrency)
	require.Equal(t, DefaultBaiduNetdiskUploadBufferBudget, settings.UploadBufferBudgetBytes)
	require.Len(t, observed, 1)
	require.Equal(t, 1, repo.setCalls)

	next, err := svc.Snapshot(context.Background())
	require.NoError(t, err)
	require.Equal(t, settings, next)
}

func TestBaiduNetdiskRuntimeSettingsRejectsInvalidValuesAndIgnoresIntervalOverride(t *testing.T) {
	repo := &baiduRuntimeSettingRepo{values: map[string]string{}}
	svc := NewBaiduNetdiskRuntimeSettingsService(repo)
	badConcurrency := 0
	_, err := svc.Update(context.Background(), BaiduNetdiskRuntimeSettingsUpdate{CompressionConcurrency: &badConcurrency})
	require.Error(t, err)
	require.Zero(t, repo.setCalls)

	repo.values[SettingKeyBaiduNetdiskCheckIntervalSeconds] = "5"
	settings, err := svc.Snapshot(context.Background())
	require.NoError(t, err)
	require.Equal(t, DefaultBaiduNetdiskCheckIntervalSeconds, settings.CheckIntervalSeconds)
}

func TestBaiduNetdiskRuntimeSettingsDoesNotExposeSecretLikeFields(t *testing.T) {
	repo := &baiduRuntimeSettingRepo{values: map[string]string{"secret_key_ciphertext": "never"}}
	svc := NewBaiduNetdiskRuntimeSettingsService(repo)
	settings, err := svc.Snapshot(context.Background())
	require.NoError(t, err)
	payload, err := json.Marshal(settings)
	require.NoError(t, err)
	require.NotContains(t, string(payload), "secret_key_ciphertext")
}
