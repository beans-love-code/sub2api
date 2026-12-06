package service

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
	"unicode"
)

// CleanBaiduNetdiskModelName converts a provider model id into one safe path
// segment. Model ids are user/provider data, so they must never be allowed to
// introduce an extra directory level or escape the configured root.
func CleanBaiduNetdiskModelName(value string) (string, error) {
	value = strings.TrimSpace(strings.ReplaceAll(value, "\\", "/"))
	if value == "" {
		return "", errors.New("model name is required")
	}
	parts := strings.FieldsFunc(value, func(r rune) bool { return r == '/' || r == '\\' })
	if len(parts) != 1 || parts[0] == "." || parts[0] == ".." {
		return "", errors.New("model name must be a single path segment")
	}
	name := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return '-'
		}
		return r
	}, parts[0])
	name = strings.Trim(name, ".-")
	if name == "" || name == "." || name == ".." || path.Base(name) != name {
		return "", errors.New("model name is invalid")
	}
	return name, nil
}

// BuildBaiduNetdiskUploadRemoteDir returns the canonical directory for one
// model and source date: <root>/<YYYY-MM-DD>/<model>.
func BuildBaiduNetdiskUploadRemoteDir(root string, sourceDate time.Time, modelName string) (string, error) {
	root, err := cleanRemoteRoot(root)
	if err != nil {
		return "", err
	}
	model, err := CleanBaiduNetdiskModelName(modelName)
	if err != nil {
		return "", err
	}
	if sourceDate.IsZero() {
		return "", errors.New("source date is required")
	}
	return path.Join(root, sourceDate.UTC().Format("2006-01-02"), model), nil
}

func BuildBaiduNetdiskUploadZipName(modelName string, sourceDate time.Time, partNo int) (string, error) {
	model, err := CleanBaiduNetdiskModelName(modelName)
	if err != nil {
		return "", err
	}
	if sourceDate.IsZero() {
		return "", errors.New("source date is required")
	}
	if partNo <= 0 || partNo > 99999 {
		return "", errors.New("archive part number is invalid")
	}
	return fmt.Sprintf("%s-%s-part-%05d.zip", model, sourceDate.UTC().Format("2006-01-02"), partNo), nil
}

func BuildBaiduNetdiskUploadRemotePath(root string, sourceDate time.Time, modelName string, partNo int) (string, error) {
	dir, err := BuildBaiduNetdiskUploadRemoteDir(root, sourceDate, modelName)
	if err != nil {
		return "", err
	}
	name, err := BuildBaiduNetdiskUploadZipName(modelName, sourceDate, partNo)
	if err != nil {
		return "", err
	}
	return path.Join(dir, name), nil
}
