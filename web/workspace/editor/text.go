package editor

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/pkg/fsx"
)

// LocalConfig is the editor path of the local configuration overlay; it may be created by a first save.
const LocalConfig = "$/config.local.yml"

// MissingDigest is the digest of a file that does not exist yet and may be created.
const MissingDigest = "missing"

// Text is a text file with the digest a later save must send back.
type Text struct {
	Data   string `json:"data" jsonschema:"File content"`
	Digest string `json:"digest" jsonschema:"Revision digest to send back when saving"`
}

// Save is a text save: the content replaces the file read with Digest.
type Save struct {
	Path    string `json:"path" validate:"required"`
	Content string `json:"content" validate:"required"`
	Digest  string `json:"digest"`
}

// ReadText reads the text file name with its revision digest.
func (p *Project) ReadText(name string) (Text, error) {
	path, err := p.ParsePath(name)
	if err != nil {
		return Text{}, err
	}
	content, err2 := fsx.ReadTextFile(path)
	if err2 != nil {
		if name == LocalConfig && errors.Is(err2, os.ErrNotExist) {
			return Text{Digest: MissingDigest}, nil
		}
		return Text{}, err2
	}
	return Text{Data: view(path, content), Digest: Digest([]byte(content))}, nil
}

// view masks the credentials of a configuration file (config.MaskConfigFile); other files are shown as they are.
func view(path, content string) string {
	if IsConfigFile(path) {
		return config.MaskConfigFile(content)
	}
	return content
}

// IsConfigFile reports whether the file at path is a YAML document, which may hold credentials; a backup copy of
// one (`config.yml.bak`, `config.yml.pre-upgrade-<time>.bak`) counts.
func IsConfigFile(path string) bool {
	name := strings.ToLower(filepath.Base(path))
	ext := filepath.Ext(name)
	if ext == ".bak" {
		name = strings.TrimSuffix(name, ext)
		if i := strings.Index(name, ".pre-upgrade-"); i >= 0 {
			name = name[:i]
		}
		ext = filepath.Ext(name)
	}
	return ext == ".yml" || ext == ".yaml"
}

// ReadTexts reads several text files; paths that do not exist are left out.
func (p *Project) ReadTexts(names []string) (map[string]string, error) {
	files := make(map[string]string, len(names))
	for _, name := range names {
		real, err := p.ParsePath(name)
		if err != nil {
			return nil, err
		}
		if !fsx.Exists(real) {
			continue
		}
		content, readErr := fsx.ReadTextFile(real)
		if readErr != nil {
			return nil, readErr
		}
		files[name] = view(real, content)
	}
	return files, nil
}

// WriteText saves a text file using the digest it was read with and returns the new digest; goSource reports
// that a Go source file changed, so the built binary is stale.
func (p *Project) WriteText(args Save) (digest string, goSource bool, err error) {
	if args.Digest == "" {
		return "", false, &Error{http.StatusPreconditionRequired, "Read the file before saving; its original digest is required"}
	}
	if len(strings.TrimSpace(args.Content)) == 0 {
		return "", false, &Error{400, "Content cannot be empty"}
	}
	path, err := p.ParsePath(args.Path)
	if err != nil {
		return "", false, err
	}
	// Compare the browser's version first, then pass the exact bytes to the
	// canonical-path writer, which rechecks them under the shared write lock.
	expected, err := os.ReadFile(path)
	create := args.Path == LocalConfig && args.Digest == MissingDigest
	if err != nil {
		if !os.IsNotExist(err) {
			return "", false, err
		}
		if !create {
			return "", false, &Error{http.StatusBadRequest, "File not found"}
		}
	} else if create || Digest(expected) != args.Digest {
		return "", false, &Error{http.StatusConflict, "The file changed since it was read; reload it before saving"}
	}
	content, write := args.Content, config.WriteSourceAtomic
	if IsConfigFile(path) {
		write = config.WriteConfigAtomic
		if content, err = config.RestoreConfigFile(content, string(expected)); err != nil {
			return "", false, &Error{http.StatusConflict, err.Error()}
		}
	}
	if writeErr := write(path, expected, []byte(content)); writeErr != nil {
		if strings.Contains(writeErr.Error(), "conflict") {
			return "", false, &Error{http.StatusConflict, "The file changed while saving; reload it before saving"}
		}
		return "", false, writeErr
	}
	return Digest([]byte(content)), strings.HasSuffix(path, ".go"), nil
}
