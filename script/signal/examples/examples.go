// Package examples embeds the example rules of the signal runner, so that hosts import them instead of keeping
// copies. Each file is <meta.name>.js.
package examples

import (
	"embed"
	"io/fs"
	"slices"
	"strings"
)

//go:embed *.js
var files embed.FS

// FS holds the example sources.
func FS() fs.FS { return files }

// Names lists the examples.
func Names() []string {
	list, _ := fs.Glob(files, "*.js")
	for i, n := range list {
		list[i] = strings.TrimSuffix(n, ".js")
	}
	slices.Sort(list)
	return list
}

// Source is the script of one example.
func Source(name string) (string, error) {
	raw, err := files.ReadFile(name + ".js")
	return string(raw), err
}
