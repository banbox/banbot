//go:build !unix

package entry

import "os"

func openMCPConfigFile(root *os.Root, _ *os.File, name string) (*os.File, error) {
	return root.Open(name)
}
