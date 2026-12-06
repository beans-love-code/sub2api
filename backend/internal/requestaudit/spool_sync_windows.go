//go:build windows

package requestaudit

// Windows has no portable directory fsync equivalent. Rename operations use
// MOVEFILE_WRITE_THROUGH; directory sync remains an explicit, controlled no-op.
func syncDirectory(string) error { return nil }
