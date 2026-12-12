// Package store — fs.go: tiny filesystem helpers.
//
// Kept in a separate file so the SQLite migration / query surface in
// sqlite.go stays focused on database semantics.
package store

import "os"

// mkdirAll is a thin wrapper over os.MkdirAll that is safe to call with
// an empty string (returns nil) and never panics on permission errors —
// those bubble up to the caller, which logs and decides to retry or
// surface the error.
func mkdirAll(path string, perm os.FileMode) error {
	if path == "" {
		return nil
	}
	return os.MkdirAll(path, perm)
}
