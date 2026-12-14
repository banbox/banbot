package derive

// opcode is the resolved form of instruction.Op. Compile resolves it once so
// the evaluator hot path switches on a small integer instead of comparing
// strings. The string name stays the serialized/canonical identity.
type opcode uint8

const (
	opInvalid opcode = iota
	opRead
	opNumber
	// pointwise
	opIf
	opNz
	opMin
	opMax
	opMean
	opSum
	opNeg
	opNot
	opAbs
	opLog
	opExp
	opSqrt
	opSign
	opAdd
	opSub
	opMul
	opDiv
	opPow
	opEq
	opNe
	opGt
	opGe
	opLt
	opLe
	opAnd
	opOr
	opClip
	// rolling
	opLag
	opDelta
	opRet
	opMA
	opEMA
	opStd
	opZScore
	opHighest
	opLowest
	opTSum
	opCorr
	opBeta
)

var opcodeByName = map[string]opcode{
	"read": opRead, "number": opNumber,
	"if": opIf, "nz": opNz, "min": opMin, "max": opMax, "mean": opMean, "sum": opSum,
	"neg": opNeg, "!": opNot, "abs": opAbs, "log": opLog, "exp": opExp, "sqrt": opSqrt, "sign": opSign,
	"+": opAdd, "-": opSub, "*": opMul, "/": opDiv, "^": opPow,
	"==": opEq, "!=": opNe, ">": opGt, ">=": opGe, "<": opLt, "<=": opLe,
	"&&": opAnd, "||": opOr, "clip": opClip,
	"lag": opLag, "delta": opDelta, "ret": opRet, "ma": opMA, "ema": opEMA, "std": opStd,
	"zscore": opZScore, "highest": opHighest, "lowest": opLowest, "tsum": opTSum,
	"corr": opCorr, "beta": opBeta,
}

// moments reports whether the rolling op tracks second moments.
func (c opcode) moments() bool {
	return c == opStd || c == opZScore || c == opCorr || c == opBeta
}
