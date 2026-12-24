package runcfg

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
)

// Workspace is the operator's own configuration: its files in merge order, then --config-data.
type Workspace struct {
	Files  []string
	Inline string
}

// workspaceDir names the added layers, so they never collide with a client's file names.
const workspaceDir = "workspace/"

// Under lays the workspace configuration below the configs a client submitted: a key the client omits takes the
// workspace value, and database.url (the one credential taken from the workspace) stays server side. See
// config.CleanSubmitted and config.WorkspaceLayer. databaseOnly lays only the database section, for a re-run of a
// stored configuration. scrub removes those credentials from a message that goes to the client.
func (w Workspace) Under(expand func(string) (string, error), configs map[string]string, paths []string,
	databaseOnly bool) (merged map[string]string, order []string, scrub func(string) string, err error) {
	merged = maps.Clone(configs)
	declared := make(map[string]bool)
	for name, text := range configs {
		cleaned, keys, err := config.CleanSubmitted([]byte(text))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%s: %w", name, err)
		}
		merged[name] = string(cleaned)
		for key, ok := range keys {
			declared[key] = declared[key] || ok
		}
	}
	var secrets []string
	add := func(name, source string, data []byte) error {
		layer, found, err := config.WorkspaceLayer(data, config.EnvExpandAll(), databaseOnly, declared)
		if err != nil {
			return errors.New("the workspace configuration " + filepath.Base(source) + " is not valid YAML")
		}
		secrets = append(secrets, found...)
		if layer == nil {
			return nil
		}
		// relative paths of the file keep their base once the layer is a copy elsewhere
		if layer, err = contents(expand, source, layer); err != nil {
			return err
		}
		merged[name], order = string(layer), append(order, name)
		return nil
	}
	for i, file := range w.Files {
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, nil, nil, errors.New("the workspace configuration " + filepath.Base(file) + " could not be read")
		}
		if err := add(fmt.Sprintf("%s%d-%s", workspaceDir, i, filepath.Base(file)), file, data); err != nil {
			return nil, nil, nil, err
		}
	}
	if strings.TrimSpace(w.Inline) != "" {
		source, err := expand("config-data.yml")
		if err != nil {
			return nil, nil, nil, err
		}
		if err := add(workspaceDir+"config-data.yml", source, []byte(w.Inline)); err != nil {
			return nil, nil, nil, err
		}
	}
	order = append(order, paths...)
	return merged, order, func(text string) string { return config.Scrub(text, secrets) }, nil
}
