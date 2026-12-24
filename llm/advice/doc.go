// Package advice is the decision core for model-assisted trading: the model proposes, code decides.
//
// A caller freezes what the model may see into a Snapshot, states the limits in Bounds and asks an Engine.
// The answer passes the hard rules of Validate, which can only reduce risk and never adjust an out-of-range
// value; every failure yields the zero Verdict ("no action"). Each decision is written to a Store before its
// verdict is returned, and a recording exported from the store can be replayed.
package advice
