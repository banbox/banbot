package channel

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/pkg/fsx"
)

// readLangFileFrom reads resDir/<lang>/<name>, falling back to the en-US file of the same name. The message
// catalogs live next to the data directory; rpc is their only consumer.
func readLangFileFrom(resDir, lang, name string) (string, error) {
	path := filepath.Join(resDir, lang, name)
	if !fsx.Exists(path) {
		path2 := filepath.Join(resDir, "en-US", name)
		if !fsx.Exists(path2) {
			return "", fmt.Errorf("lang file not found: %s", path)
		}
		path = path2
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(content), nil
}
