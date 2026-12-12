package kb

import (
	"strings"

	"github.com/banbox/banbot/internal/registry"
)

// references are generated reference sections: the package that owns the content registers a generator for a
// marker comment, and GetKB replaces the marker in the topic text with the generated text. kb never imports
// the owning package.
var references = registry.New[string, func(lang string) string]("kb reference")

// RegisterReference registers gen as the generator of marker (an HTML comment inside a topic file). It panics
// on a duplicate marker.
func RegisterReference(marker string, gen func(lang string) string) {
	references.MustRegister(marker, gen)
}

// expandReferences replaces every registered marker of text with its generated section.
func expandReferences(text, lang string) string {
	for _, marker := range references.Keys() {
		if strings.Contains(text, marker) {
			text = strings.Replace(text, marker, strings.TrimSpace(references.Get(marker)(lang)), 1)
		}
	}
	return text
}
