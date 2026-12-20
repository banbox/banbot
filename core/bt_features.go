package core

// BtFeatureLevel is the backtest capability level of this banbot build. bansite parses this declaration from the
// module source it is about to compile and refuses to build a binary whose level is below what the backtest keys of
// its config need. Keep the declaration on one line: `const BtFeatureLevel = N`. What each level introduced is
// listed in doc/project/01_foundation.md ("回测能力级别").
const BtFeatureLevel = 22
