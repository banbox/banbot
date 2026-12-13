//go:build !unix

package report

import "os"

const snapshotOpenFlags = os.O_RDONLY
