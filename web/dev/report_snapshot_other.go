//go:build !unix

package dev

import "os"

const reportSnapshotOpenFlags = os.O_RDONLY
