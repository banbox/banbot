package kb

import (
	"embed"
	"fmt"
	"strings"
)

//go:embed skills/*.md
var skills embed.FS

// ListSkills returns the names usable with GetSkill.
func ListSkills() []string {
	entries, _ := skills.ReadDir("skills")
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, strings.TrimSuffix(entry.Name(), ".md"))
	}
	return names
}

// GetSkill reads one embedded workflow by its public name.
func GetSkill(name string) (string, error) {
	for _, id := range ListSkills() {
		if name == id {
			data, err := skills.ReadFile("skills/" + id + ".md")
			return string(data), err
		}
	}
	return "", fmt.Errorf("kb: unknown skill %q", name)
}
