// Package testkit is the sanctioned constructor set for tests outside execution/ that need a real execution
// stack (store, simulated venue, Hub transport) as a fixture. The business layer and other consumers are not
// allowed to import execution/store, execution/hub or execution/venue (enforced by internal/archtest, test files
// included); a test that has to build the real thing does it through testkit, and everything else it needs is the
// capability vocabulary of execution/account.
//
// testkit is test-only: no non-test package may import it (enforced by internal/archtest).
package testkit
