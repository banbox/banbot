// Package expr compiles a restricted, declarative factor language to native DAGs. Source text is parsed by
// the shared front end (pkg/exprlang); this package owns the factor reference forms, the operator catalogue
// (factor/core OpDef registry) and the lowering to *fcore.Node.
package expr

import (
	"errors"
	"fmt"

	"github.com/banbox/banbot/pkg/exprlang"
)

const (
	maxText        = 16 * 1024
	maxTotalText   = 256 * 1024
	maxNodes       = 8192
	maxDepth       = 64
	maxDefinitions = 512
)

// parse parses one definition; count accumulates the AST size of the whole specification.
func parse(path, source string, count *int) (*exprlang.Node, error) {
	n, err := exprlang.Parse(source, exprlang.Limits{MaxBytes: maxText, MaxNodes: maxNodes, MaxDepth: maxDepth}, count)
	if err != nil {
		var se *exprlang.Error
		if errors.As(err, &se) {
			line, col := exprlang.Locate(source, se.Offset)
			return nil, fmt.Errorf("%s:%d:%d: %s", path, line, col, se.Msg)
		}
		return nil, err
	}
	return n, nil
}
