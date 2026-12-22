//go:build !linux && !windows && !darwin

package store

import "fmt"

type ownerLock struct{}

func acquireOwnerLock(dbPath string) (*ownerLock, error) {
	return nil, fmt.Errorf("go-sqlite-store single-owner locking is unsupported on this platform: %w", ErrUnsupportedPlatform)
}

func (l *ownerLock) close() error { return nil }
