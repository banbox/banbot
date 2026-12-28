package advice

import (
	"errors"
	"strings"
)

// codedError gives an error a reason code without changing its text.
type codedError struct {
	code string
	error
}

func (e codedError) Unwrap() error { return e.error }

func coded(code string, err error) error { return codedError{code, err} }

// fieldCode is the code of an optional field that is missing or given although the action does not take it.
func fieldCode(n need, missing string) string {
	if n == absent {
		return CodeExtraField
	}
	return missing
}

// ErrorReason is the reason code of a rule that Validate or Record.Apply reported as broken, else fallback.
func ErrorReason(err error, fallback string) string {
	var rule codedError
	if errors.As(err, &rule) {
		return rule.code
	}
	return fallback
}

// setReason starts the Error of a proposal without a usable answer with "<code>: ". The code is the one of the
// failed call, else the one of the rule that cause broke, else code, else the status. Other kinds keep their
// error text.
func (r *Record) setReason(code string, cause error) {
	if r.Kind != KindPropose || r.Status == StatusOK {
		return
	}
	var rule codedError
	switch {
	case r.ErrorCode != "": // Error starts with it already
		return
	case errors.As(cause, &rule):
		code = rule.code
	case code == "":
		code = string(r.Status)
	}
	r.Error = code + ": " + r.Error
}

// ReasonCode says why a record of an entry proposal brings no entry: CodeModelNone, the code its Error starts
// with, or else its status. It is "" for an answer that allows an entry.
func ReasonCode(r Record) string {
	if r.Status == StatusOK {
		if r.Verdict.Allow {
			return ""
		}
		return CodeModelNone
	}
	code, _, found := strings.Cut(r.Error, ": ")
	if found && code != "" && !strings.ContainsFunc(code, func(c rune) bool { return c != '_' && (c < 'a' || c > 'z') && (c < '0' || c > '9') }) {
		return code
	}
	return string(r.Status)
}
