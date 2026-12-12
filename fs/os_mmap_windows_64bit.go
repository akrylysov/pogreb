//go:build windows && (amd64 || arm64)
// +build windows
// +build amd64 arm64

package fs

const maxMmapSize = 1 << 48
