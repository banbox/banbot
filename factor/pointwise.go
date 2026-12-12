package factor

// Constant broadcasts a finite value on the plan's explicit decision grid.
// It has no source subscription; the snapshot still supplies the active SIDs.
func Constant(value float64, timeframe string) *Node {
	n := node("constant", TS)
	n.Spec.TimeFrame = timeframe
	n.Spec.Parameters["value"] = value
	return n
}

func Add(a, b *Node) *Node   { return node("add", TS, a, b) }
func Sub(a, b *Node) *Node   { return node("sub", TS, a, b) }
func Mul(a, b *Node) *Node   { return node("mul", TS, a, b) }
func Div(a, b *Node) *Node   { return node("div", TS, a, b) }
func Pow(a, b *Node) *Node   { return node("pow", TS, a, b) }
func Min(a, b *Node) *Node   { return node("min", TS, a, b) }
func Max(a, b *Node) *Node   { return node("max", TS, a, b) }
func Neg(input *Node) *Node  { return node("neg", TS, input) }
func Abs(input *Node) *Node  { return node("abs", TS, input) }
func Log(input *Node) *Node  { return node("log", TS, input) }
func Sqrt(input *Node) *Node { return node("sqrt", TS, input) }

// Positive rejects nonpositive observations before downstream arithmetic.
func Positive(input *Node) *Node { return node("positive", TS, input) }

// Sign maps strictly positive values to 1, negative values to -1, and zero to 0.
func Sign(input *Node) *Node { return node("sign", TS, input) }

// Clip clamps valid observations to [lo, hi] (requires finite lo <= hi).
func Clip(input *Node, lo, hi float64) *Node {
	n := node("clip", TS, input)
	n.Spec.Parameters["lo"] = lo
	n.Spec.Parameters["hi"] = hi
	return n
}

func Gt(a, b *Node) *Node { return node("gt", TS, a, b) }
func Ge(a, b *Node) *Node { return node("ge", TS, a, b) }
func Lt(a, b *Node) *Node { return node("lt", TS, a, b) }
func Le(a, b *Node) *Node { return node("le", TS, a, b) }

// Where selects thenNode when cond is Valid and cond > 0, otherwise elseNode.
// When cond is Valid, only the selected branch needs to be Valid; unselected
// domain errors (such as Log(x) when x <= 0) do not invalidate the result.
func Where(cond, thenNode, elseNode *Node) *Node {
	return node("where", TS, cond, thenNode, elseNode)
}
