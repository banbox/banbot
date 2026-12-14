package channel

import (
	"strings"
	"testing"
)

// Bad rpc_channels entries must come back as constructor errors (never panics),
// so startup fails with a message naming the channel.
func TestChannelConstructorsReturnConfigErrors(t *testing.T) {
	badType := map[string]interface{}{"type": "x", "msg_types": 5}
	cases := []struct {
		name string
		want string
		make func() error
	}{
		{"webhook", "rpc_channels.bad is invalid", func() error {
			_, err := NewWebHook("bad", badType)
			return err
		}},
		{"wework-missing", "rpc_channels.bad", func() error {
			_, err := NewWeWork("bad", map[string]interface{}{"type": "wework"})
			return err
		}},
		{"wework-bad-hook", "rpc_channels.bad is invalid", func() error {
			_, err := NewWeWork("bad", badType)
			return err
		}},
		{"email-missing-touser", "`touser` is required", func() error {
			_, err := NewEmail("bad", map[string]interface{}{"type": "mail"}, nil)
			return err
		}},
		{"telegram-bad-hook", "rpc_channels.bad is invalid", func() error {
			_, err := newTelegram("bad", badType, nil)
			return err
		}},
		{"telegram-bad-chat-id", "chat_id", func() error {
			tg, err := newTelegram("bad", map[string]interface{}{
				"type": "telegram", "token": "123:abc", "chat_id": "not-a-number",
			}, nil)
			if tg != nil {
				t.Errorf("telegram must be nil on error")
			}
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.make()
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func TestBuildChannelsSurfacesConstructorError(t *testing.T) {
	_, err := buildChannel(Deps{}, "w", map[string]interface{}{"type": "wework"})
	if err == nil || !strings.Contains(err.Error(), "rpc_channels.w") {
		t.Fatalf("want rpc_channels.w error, got %v", err)
	}
}
