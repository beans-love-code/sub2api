//go:build windows

package requestaudit

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

func TestWindowsSpoolOpenOptionsAllowDeleteSharing(t *testing.T) {
	options := windowsSpoolOpenOptionsFor(os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)

	require.NotZero(t, options.shareMode&windows.FILE_SHARE_DELETE)
	require.Equal(
		t,
		uint32(windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE),
		options.shareMode,
	)
	require.Equal(t, uint32(windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_OPEN_REPARSE_POINT), options.flagsAndAttributes)
	require.NotZero(t, options.flagsAndAttributes&windows.FILE_FLAG_OPEN_REPARSE_POINT)
}

func TestWindowsSpoolOpenOptionsMapFileFlags(t *testing.T) {
	tests := []struct {
		name       string
		flag       int
		wantAccess uint32
		wantCreate uint32
		wantAttrs  uint32
	}{
		{name: "read only", flag: os.O_RDONLY, wantAccess: windows.GENERIC_READ, wantCreate: windows.OPEN_EXISTING, wantAttrs: windows.FILE_ATTRIBUTE_READONLY | windows.FILE_FLAG_OPEN_REPARSE_POINT},
		{name: "write create exclusive", flag: os.O_WRONLY | os.O_CREATE | os.O_EXCL, wantAccess: windows.GENERIC_WRITE, wantCreate: windows.CREATE_NEW, wantAttrs: windows.FILE_ATTRIBUTE_READONLY | windows.FILE_FLAG_OPEN_REPARSE_POINT},
		{name: "read write create truncate", flag: os.O_RDWR | os.O_CREATE | os.O_TRUNC, wantAccess: windows.GENERIC_READ | windows.GENERIC_WRITE, wantCreate: windows.CREATE_ALWAYS, wantAttrs: windows.FILE_ATTRIBUTE_READONLY | windows.FILE_FLAG_OPEN_REPARSE_POINT},
		{name: "create existing", flag: os.O_WRONLY | os.O_CREATE, wantAccess: windows.GENERIC_WRITE, wantCreate: windows.OPEN_ALWAYS, wantAttrs: windows.FILE_ATTRIBUTE_READONLY | windows.FILE_FLAG_OPEN_REPARSE_POINT},
		{name: "truncate existing", flag: os.O_WRONLY | os.O_TRUNC, wantAccess: windows.GENERIC_WRITE, wantCreate: windows.TRUNCATE_EXISTING, wantAttrs: windows.FILE_ATTRIBUTE_READONLY | windows.FILE_FLAG_OPEN_REPARSE_POINT},
		{name: "append", flag: os.O_RDWR | os.O_APPEND, wantAccess: windows.GENERIC_READ | windows.FILE_APPEND_DATA, wantCreate: windows.OPEN_EXISTING, wantAttrs: windows.FILE_ATTRIBUTE_READONLY | windows.FILE_FLAG_OPEN_REPARSE_POINT},
		{name: "sync", flag: os.O_WRONLY | os.O_SYNC, wantAccess: windows.GENERIC_WRITE, wantCreate: windows.OPEN_EXISTING, wantAttrs: windows.FILE_ATTRIBUTE_READONLY | windows.FILE_FLAG_WRITE_THROUGH | windows.FILE_FLAG_OPEN_REPARSE_POINT},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := windowsSpoolOpenOptionsFor(test.flag, 0)
			require.Equal(t, test.wantAccess, options.access)
			require.Equal(t, test.wantCreate, options.creationDisposition)
			require.Equal(t, test.wantAttrs, options.flagsAndAttributes)
		})
	}
}

func TestWindowsSyncDirectoryIsControlledNoop(t *testing.T) {
	require.NoError(t, syncDirectory(filepath.Join(t.TempDir(), "missing")))
}

func TestWindowsSpoolCommitRenamesLockedFile(t *testing.T) {
	ops := defaultSpoolWriterOps()
	ops.syncDirectory = func(string) error { return nil }
	writer, err := newSpoolWriterWithOps(t.TempDir(), "windows-locked-commit", ops)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = writer.Discard()
		_ = writer.Close()
	})
	require.NoError(t, writer.AppendString(spoolFrameCompletion, `{"complete":true}`))

	readyPath, err := writer.Commit()

	require.NoError(t, err)
	require.FileExists(t, readyPath)
	_, err = os.Stat(writer.OpenPath())
	require.ErrorIs(t, err, os.ErrNotExist)
}
