package deploy

import "testing"

func TestLocalRequestAllow(t *testing.T) {
	base := LocalRequest{Host: "localhost:8000", RemoteLocal: true, Scheme: "http"}
	post := base
	post.Post, post.ContentType = true, "application/json"
	big := post
	big.BodyLen = 5000
	cross := base
	cross.Origin = "http://evil.test"
	remote := base
	remote.RemoteLocal = false
	same := base
	same.Origin = "http://localhost:8000"
	for name, c := range map[string]struct {
		req  LocalRequest
		want int
	}{"get": {base, 0}, "post": {post, 0}, "big": {big, 400}, "cross": {cross, 403}, "remote": {remote, 403}, "same": {same, 0},
		"form": {LocalRequest{Host: "localhost", RemoteLocal: true, Post: true, ContentType: "text/plain"}, 400}} {
		if got := c.req.Allow(); got != c.want {
			t.Errorf("%s: got %d want %d", name, got, c.want)
		}
	}
}
