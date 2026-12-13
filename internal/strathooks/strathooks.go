// Package strathooks holds the capability token that gates the engine-facing kernel of a strategy job.
//
// strat keeps the per-bar state of a job unexported and hands the engine (strat/engine and its callers) a kernel
// through strat.Kernel. The token type lives in an internal package, so only packages of this module can name it:
// strategy code in other modules sees no way to reach the kernel.
package strathooks

// Token proves that the caller is part of the engine side of this module.
type Token struct{}
