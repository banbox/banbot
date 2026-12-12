package research

import (
	"os"
	"path/filepath"
	"strings"
)

// HasParentComponent reports whether a slash or backslash separated path contains a ".." element.
func HasParentComponent(path string) bool {
	for _, part := range strings.FieldsFunc(path, func(r rune) bool { return r == '/' || r == '\\' }) {
		if part == ".." {
			return true
		}
	}
	return false
}

// within reports whether path is parent itself or lies below it.
func within(path, parent string) bool {
	rel, err := filepath.Rel(parent, path)
	if err != nil || rel == "." || rel == ".." {
		return err == nil && rel == "."
	}
	return !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}
