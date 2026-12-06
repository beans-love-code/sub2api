//go:build !darwin && !linux && !windows

package requestaudit

func renameSpoolNoReplace(oldPath, newPath string) error {
	return renameSpoolNoReplaceByLink(oldPath, newPath)
}
