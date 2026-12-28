package hub

import "github.com/banbox/banbot/execution/wireclone"

// HubCloner compiles a deep copy of T once per type. LocalHubPort copies every request and response with it so
// a caller never aliases Hub state (and the Hub never keeps a pointer into a caller's command), which is what
// the socket's serialization used to guarantee.
func HubCloner[T any]() func(T) T { return wireclone.Cloner[T]() }
