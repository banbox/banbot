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
// Which names a reference may read is the EnvPolicy of the parse; the zero value disables expansion, so a
// caller that never chose a policy cannot read the process environment. With a policy that allows it, every
// string value of every configuration layer (file, --config-data, stdin) may reference the environment:
//
//	${VAR}           the value of VAR; unset or empty is a configuration error (env_var_missing)
//	${VAR:-default}  the value of VAR, or default when VAR is unset or empty
//	$${              a literal "${" (escape); a bare "$" and "$VAR" are never expanded
//
// Expansion works on parsed values, after YAML decoding: map keys, comments and the YAML structure are never
// expanded, and an expanded value cannot change the document. A plain (unquoted) scalar is typed after
// expansion, so `port: ${PORT}` yields an integer; a quoted scalar stays a string. Errors name the field and
// the variable, never a value. A problem is fatal only when the field is still supplied by that layer after
// the layers are merged: a ${VAR} that a later layer overrides (config.yml placeholders overridden by
// config.local.yml) needs no variable.
//
// Values that came out of an expansion never appear in an Issue, error, warning or snapshot message: the
// parse remembers them and scrubs every message it returns (see scrubEnv).
var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// EnvPolicy decides what a ${VAR} reference in configuration text may read. The zero value disables
// expansion: a reference is the typed issue env_expand_disabled (fatal when the field survives the layer
// merge). A command line chooses EnvExpandAll; a host that parses configuration it did not write (a web
// service validating user submissions) keeps the zero value or supplies EnvAllow / EnvLookup. A host that only
// stores and redisplays configurations (it never runs them) chooses EnvKeepLiteral.
type EnvPolicy struct {
	mode   envMode
	lookup func(name string) (string, bool)
	// tolerateMissing turns an unset ${VAR} (env_var_missing) into a warning and an empty value instead of a
	// configuration error. See TolerateMissing.
	tolerateMissing bool
}

type envMode uint8

const (
	envDisabled envMode = iota
	envAll
	envFunc
	envKeep
)

// NoEnvExpandFlag is the name, and NoEnvExpandUsage the help text, of the command-line switch every command that
// loads configuration offers (cmdkit.EnvFlag binds it for the CLI, the web server binds it for itself).
const (
	NoEnvExpandFlag  = "no-env-expand"
	NoEnvExpandUsage = "reject ${VAR} references in the configuration (env_expand_disabled) instead of reading the process environment"
)

// EnvForCommand is the policy of a command line: references read the process environment (the operator owns the
// command line, the files and the environment) unless the command was given --no-env-expand.
func EnvForCommand(noExpand bool) EnvPolicy {
	if noExpand {
		return EnvDisabled()
	}
	return EnvExpandAll()
}

// EnvDisabled is the zero policy: ${VAR} references are rejected with env_expand_disabled.
func EnvDisabled() EnvPolicy { return EnvPolicy{} }

// EnvExpandAll lets a reference read any variable of the process environment (the command-line behaviour).
func EnvExpandAll() EnvPolicy { return EnvPolicy{mode: envAll} }

// EnvAllow lets a reference read only the listed variables of the process environment; any other name is
// treated as unset.
func EnvAllow(names ...string) EnvPolicy {
	allowed := make(map[string]bool, len(names))
	for _, name := range names {
		allowed[name] = true
	}
	return EnvLookup(func(name string) (string, bool) {
		if !allowed[name] {
			return "", false
		}
		return os.LookupEnv(name)
	})
}

// EnvLookup lets a reference read what fn returns; ok=false (or an empty value) is an unset variable. A nil
// fn disables expansion.
func EnvLookup(fn func(name string) (string, bool)) EnvPolicy {
	if fn == nil {
		return EnvPolicy{}
	}
	return EnvPolicy{mode: envFunc, lookup: fn}
}

// EnvKeepLiteral parses a reference as plain text: `${VAR}`, `${VAR:-x}` and `$${` stay in the value exactly as
// written, raise no issue and read no variable. It is for hosts that store and redisplay configurations they never
// run. The resulting Spec is marked (Spec.EnvLiteral): its placeholder text is not a value, so ForRuntime refuses
// it with env_literal_not_runnable, and the YAML it writes (MarshalYAML, EffectiveYAML) keeps the placeholders
// unescaped. A field typed other than string (`port: ${PORT}`) holds text and fails or warns like any other text
// of the wrong type. Never use it for a configuration that will run.
func EnvKeepLiteral() EnvPolicy { return EnvPolicy{mode: envKeep} }

// TolerateMissing returns the policy with unset ${VAR} references downgraded from a configuration error to a
// warning (Spec.Warnings): the field stays empty. It is for the web workbench, which must open and browse data
// and backtests without exchange credentials; a command that trades keeps the strict policy. Other env problems
// (invalid reference, expansion disabled) stay errors.
func (p EnvPolicy) TolerateMissing() EnvPolicy {
	p.tolerateMissing = true
	return p
}

// Enabled reports whether the policy expands any reference.
func (p EnvPolicy) Enabled() bool { return p.mode == envAll || p.mode == envFunc }

func (p EnvPolicy) get(name string) string {
	switch p.mode {
	case envAll:
		return os.Getenv(name)
	case envFunc:
		if v, ok := p.lookup(name); ok {
			return v
		}
	}
	return ""
}

// envRef is one problem found while expanding a string.
type envRef struct {
	code, msg string
}

// expandEnvText expands the references of one string. A problem is reported once per reference and the
// reference is replaced by the empty string, so the caller decides whether it is fatal.
//
// used lists the variable values that were substituted (never the defaults written in the text).
func expandEnvText(s string, policy EnvPolicy) (text string, problems []envRef, used []string) {
	if !strings.Contains(s, "$") || policy.mode == envKeep {
		return s, nil, nil
	}
	var out strings.Builder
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
		if !policy.Enabled() {
			problems = append(problems, envRef{CodeEnvExpandDisabled, "${" + name + "} cannot be used here: environment expansion is disabled for this configuration (write $${ for a literal ${)"})
		} else if value := policy.get(name); value != "" {
			out.WriteString(value)
			used = append(used, value)
		} else if hasDef {
			out.WriteString(def)
		} else {
			problems = append(problems, envRef{CodeEnvVarMissing, fmt.Sprintf("environment variable %s is not set or empty", name)})
		}
	}
	return out.String(), problems, used
}

// expandLayerEnv decodes one YAML document into a map with every string value expanded. envPaths lists the
// leaf paths whose value came from an expansion. A problem expands the reference to the empty string and is
// returned as an issue; the caller decides whether it is fatal (a later layer may override the field).
func expandLayerEnv(raw []byte, policy EnvPolicy) (layer map[string]any, envPaths map[string]bool, envValues []string, issues []Issue, err error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, nil, nil, nil, err
	}
	if len(doc.Content) == 0 {
		return nil, nil, nil, nil, nil
	}
	envPaths = make(map[string]bool)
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
			value, problems, used := expandEnvText(n.Value, policy)
			envValues = append(envValues, used...)
			for _, p := range problems {
				issues = append(issues, Issue{Code: p.code, Field: path, Message: path + ": " + p.msg, Severity: SeverityError})
			}
			if policy.mode == envKeep {
				// a placeholder is not a literal credential
				if envPlaceholder.MatchString(strings.ReplaceAll(n.Value, "$${", "")) {
					envPaths[path] = true
				}
				return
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
	if err := doc.Content[0].Decode(&layer); err != nil {
		return nil, envPaths, envValues, nil, err
	}
	return layer, envPaths, envValues, issues, nil
}

// SubstituteEnvVars expands the references of free text outside a configuration layer (the inspector
// file) under policy; unlike a layer, an unset variable (or a disabled policy) expands to its default or
// the empty string.
func SubstituteEnvVars(content string, policy EnvPolicy) string {
	out, _, _ := expandEnvText(content, policy)
	return out
}

// EscapeEnvText encodes literal text so that loading it back yields the text unchanged: every "${" becomes
// the escape "$${". A document written from resolved values (EffectiveYAML, Spec.MarshalYAML) escapes its
// string values with it, so a value that was a literal "${...}" in the source (or that an expansion produced)
// is never expanded a second time by whichever process loads the artifact.
func EscapeEnvText(s string) string {
	if !strings.Contains(s, "${") {
		return s
	}
	return strings.ReplaceAll(s, "${", "$${")
}

// escapeEnvValues returns v with EscapeEnvText applied to every string of the tree (maps and slices are copied).
func escapeEnvValues(v any) any {
	switch x := v.(type) {
	case string:
		return EscapeEnvText(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, child := range x {
			out[k] = escapeEnvValues(child)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, child := range x {
			out[i] = escapeEnvValues(child)
		}
		return out
	}
	return v
}
