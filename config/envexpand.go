package config

import (
	"fmt"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// Environment references in configuration values.
//
// Every string value of every configuration layer (file, --config-data, stdin) may reference the process
// environment:
//
//	${VAR}           the value of VAR; unset or empty is a configuration error (env_var_missing)
//	${VAR:-default}  the value of VAR, or default when VAR is unset or empty
//	$${              a literal "${" (escape); a bare "$" and "$VAR" are never expanded
//
// Expansion works on parsed values, after YAML decoding: map keys, comments and the YAML structure are never
// expanded, and an expanded value cannot change the document. A plain (unquoted) scalar is typed after
// expansion, so `port: ${PORT}` yields an integer; a quoted scalar stays a string. Errors name the field and
// the variable, never a value.
var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// envRef is one problem found while expanding a string.
type envRef struct {
	code, msg string
}

// expandEnvText expands the references of one string. A problem is reported once per reference and the
// reference is replaced by the empty string, so the caller decides whether it is fatal.
func expandEnvText(s string) (string, []envRef) {
	if !strings.Contains(s, "$") {
		return s, nil
	}
	var out strings.Builder
	var problems []envRef
	for i := 0; i < len(s); {
		if s[i] != '$' {
			out.WriteByte(s[i])
			i++
			continue
		}
		if strings.HasPrefix(s[i:], "$${") {
			out.WriteString("${")
			i += 3
			continue
		}
		if !strings.HasPrefix(s[i:], "${") {
			out.WriteByte('$')
			i++
			continue
		}
		end := strings.IndexByte(s[i:], '}')
		if end < 0 {
			problems = append(problems, envRef{CodeEnvVarInvalid, "unterminated ${ reference (write $${ for a literal ${)"})
			break
		}
		body := s[i+2 : i+end]
		name, def, hasDef := strings.Cut(body, ":-")
		i += end + 1
		if !envNamePattern.MatchString(name) {
			problems = append(problems, envRef{CodeEnvVarInvalid, "invalid ${...} reference: a variable name is letters, digits and _ (write $${ for a literal ${)"})
			continue
		}
		if value := os.Getenv(name); value != "" {
			out.WriteString(value)
		} else if hasDef {
			out.WriteString(def)
		} else {
			problems = append(problems, envRef{CodeEnvVarMissing, fmt.Sprintf("environment variable %s is not set or empty", name)})
		}
	}
	return out.String(), problems
}

// expandLayerEnv decodes one YAML document into a map with every string value expanded. envPaths lists the
// leaf paths whose value came from an expansion. In strict mode a problem is an error carrying every issue of
// the document; in lenient mode (stored snapshots) it is returned as warnings and the reference expands empty.
func expandLayerEnv(raw []byte, lenient bool) (layer map[string]any, envPaths map[string]bool, warnings []string, err error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, nil, nil, err
	}
	if len(doc.Content) == 0 {
		return nil, nil, nil, nil
	}
	envPaths = make(map[string]bool)
	var issues []Issue
	var walk func(path string, n *yaml.Node)
	walk = func(path string, n *yaml.Node) {
		switch n.Kind {
		case yaml.MappingNode:
			for i := 0; i+1 < len(n.Content); i += 2 {
				walk(joinPath(path, n.Content[i].Value), n.Content[i+1])
			}
		case yaml.SequenceNode:
			for i, child := range n.Content {
				walk(fmt.Sprintf("%s[%d]", path, i), child)
			}
		case yaml.ScalarNode:
			if n.ShortTag() != "!!str" || !strings.Contains(n.Value, "$") {
				return
			}
			value, problems := expandEnvText(n.Value)
			for _, p := range problems {
				issues = append(issues, Issue{Code: p.code, Field: path, Message: path + ": " + p.msg, Severity: SeverityError})
			}
			if value == n.Value {
				return
			}
			envPaths[path] = true
			plain := n.Style == 0
			n.Value = value
			if plain {
				n.Tag = "" // a plain scalar is typed by its expanded text
			}
		}
	}
	walk("", doc.Content[0])
	if len(issues) > 0 {
		if !lenient {
			return nil, nil, nil, &IssueList{Issues: issues}
		}
		for _, issue := range issues {
			warnings = append(warnings, issue.Message)
		}
	}
	if err := doc.Content[0].Decode(&layer); err != nil {
		return nil, nil, nil, err
	}
	return layer, envPaths, warnings, nil
}

// SubstituteEnvVars expands the references of free text outside a configuration layer (the inspector
// file); unlike a layer, an unset variable expands to its default or the empty string.
func SubstituteEnvVars(content string) string {
	out, _ := expandEnvText(content)
	return out
}
