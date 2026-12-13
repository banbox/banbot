package channel

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
)

func TestNotificationTestDeliveryTelegram(t *testing.T) {
	const token = "123:private-token"
	for _, tc := range []struct {
		name   string
		chatID any
		status int
		body   string
		want   string
	}{
		{"int", -42, 200, `{"ok":true}`, ""},
		{"int64", int64(-42), 200, `{"ok":true}`, ""},
		{"string", "-42", 200, `{"ok":true}`, ""},
		{"rejected", -42, 200, `{"ok":false,"description":"123:private-token"}`, "provider_rejected"},
		{"http failure", -42, 403, "123:private-token", "provider_rejected"},
		{"missing ok", -42, 200, `{"description":"123:private-token"}`, "invalid_response"},
		{"trailing JSON", -42, 200, `{"ok":true}{}`, "invalid_response"},
		{"oversized", -42, 200, `{"ok":true}` + strings.Repeat(" ", notificationTestHTTPMaxBody), "invalid_response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var body struct {
					ChatID int64  `json:"chat_id"`
					Text   string `json:"text"`
				}
				if r.Method != http.MethodPost || r.URL.Path != "/bot"+token+"/sendMessage" ||
					r.Header.Get("Content-Type") != "application/json" ||
					json.NewDecoder(r.Body).Decode(&body) != nil || body.ChatID != -42 || body.Text != notificationTestText {
					t.Error("unexpected Telegram request")
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			sender := notificationTestSender{telegramBase: server.URL}
			raw := map[string]any{"token": token, "chat_id": tc.chatID, "text": "must not be sent"}
			if got := sender.send(context.Background(), "telegram", raw, nil); got != tc.want {
				t.Errorf("reason = %q, want %q", got, tc.want)
			}
			if got := calls.Load(); got != 1 {
				t.Errorf("Telegram requests = %d, want 1", got)
			}
		})
	}
}

func TestNotificationTestDeliveryTelegramProxyAndRedirect(t *testing.T) {
	var calls atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Host != "telegram.invalid" || r.URL.Path != "/bot123:private-token/sendMessage" {
			t.Error("unexpected proxy request")
		}
		http.Redirect(w, r, "/leaked", http.StatusTemporaryRedirect)
	}))
	defer proxy.Close()
	raw := map[string]any{"token": "123:private-token", "chat_id": 42, "proxy": proxy.URL}
	sender := notificationTestSender{telegramBase: "http://telegram.invalid"}
	if got := sender.send(context.Background(), "telegram", raw, nil); got != "provider_rejected" {
		t.Errorf("reason = %q, want provider_rejected", got)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("proxy requests = %d, want 1", got)
	}
}

func TestNotificationTestDeliveryTelegramTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, `{"ok":`)
		w.(http.Flusher).Flush()
		<-release
	}))
	defer server.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	sender := notificationTestSender{telegramBase: server.URL}
	raw := map[string]any{"token": "123:private-token", "chat_id": 42}
	if got := sender.send(ctx, "telegram", raw, nil); got != "timeout" {
		t.Errorf("reason = %q, want timeout", got)
	}
}

func TestNotificationTestDeliveryWeWork(t *testing.T) {
	const (
		corpSecret  = "corp&secret=private"
		accessToken = "access&token=private"
		tokenOK     = `{"errcode":0,"access_token":"` + accessToken + `"}`
	)
	for _, tc := range []struct {
		name       string
		tokenReply string
		sendReply  string
		want       string
	}{
		{"success", tokenOK, `{"errcode":0}`, ""},
		{"invalid user", tokenOK, `{"errcode":0,"invaliduser":"recipient-private"}`, "partial_delivery"},
		{"invalid party", tokenOK, `{"errcode":0,"invalidparty":"recipient-private"}`, "partial_delivery"},
		{"invalid tag", tokenOK, `{"errcode":0,"invalidtag":"recipient-private"}`, "partial_delivery"},
		{"unlicensed user", tokenOK, `{"errcode":0,"unlicenseduser":"recipient-private"}`, "partial_delivery"},
		{"send rejected", tokenOK, `{"errcode":40014,"errmsg":"` + accessToken + `"}`, "provider_rejected"},
		{"malformed send", tokenOK, `{"errmsg":"` + accessToken + `"}`, "invalid_response"},
		{"token rejected", `{"errcode":40001,"errmsg":"` + corpSecret + `"}`, "", "provider_rejected"},
		{"token missing", `{"errcode":0}`, "", "invalid_response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tokenCalls, sendCalls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/cgi-bin/gettoken":
					tokenCalls.Add(1)
					if r.Method != http.MethodGet || r.URL.Query().Get("corpsecret") != corpSecret || r.URL.Query().Get("corpid") != "corp" {
						t.Error("unexpected WeCom token request")
					}
					_, _ = io.WriteString(w, tc.tokenReply)
				case "/cgi-bin/message/send":
					sendCalls.Add(1)
					var body struct {
						ToUser  string `json:"touser"`
						AgentID string `json:"agentid"`
						MsgType string `json:"msgtype"`
						Text    struct {
							Content string `json:"content"`
						} `json:"text"`
					}
					if r.Method != http.MethodPost || r.URL.Query().Get("access_token") != accessToken ||
						json.NewDecoder(r.Body).Decode(&body) != nil || body.ToUser != "recipient-private" ||
						body.AgentID != "1000002" || body.MsgType != "text" || body.Text.Content != notificationTestText {
						t.Error("unexpected WeCom send request")
					}
					_, _ = io.WriteString(w, tc.sendReply)
				default:
					t.Error("unexpected WeCom path")
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			raw := map[string]any{"corp_id": "corp", "corp_secret": corpSecret, "agent_id": "1000002", "touser": "recipient-private"}
			sender := notificationTestSender{weworkBase: server.URL}
			if got := sender.send(context.Background(), "wework", raw, nil); got != tc.want {
				t.Errorf("reason = %q, want %q", got, tc.want)
			}
			wantSends := int32(0)
			if tc.sendReply != "" {
				wantSends = 1
			}
			if tokenCalls.Load() != 1 || sendCalls.Load() != wantSends {
				t.Errorf("token requests = %d, send requests = %d, want 1 and %d", tokenCalls.Load(), sendCalls.Load(), wantSends)
			}
		})
	}
}

func TestNotificationTestDeliveryDoesNotRetry(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()
	sender := notificationTestSender{weworkBase: server.URL}
	raw := map[string]any{"corp_id": "corp", "corp_secret": "private-secret", "agent_id": "1000002", "touser": "user"}
	if got := sender.send(context.Background(), "wework", raw, nil); got != "connection_failed" {
		t.Errorf("reason = %q, want connection_failed", got)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("requests = %d, want 1", got)
	}
}

func TestNotificationTestDeliverySMTP(t *testing.T) {
	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	fixture.Close()
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	for _, tc := range []struct {
		name string
		fail string
		want string
	}{
		{"accepted", "", ""},
		{"rejected after DATA", "reject", "provider_rejected"},
		{"malformed SMTP reply", "malformed", "invalid_response"},
		{"oversized SMTP reply", "oversized", "invalid_response"},
		{"timeout during handshake", "handshake", "timeout"},
		{"timeout awaiting DATA result", "stall", "timeout"},
		{"canceled awaiting DATA result", "cancel", "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			peerDone := make(chan error, 1)
			go func() {
				raw, err := listener.Accept()
				if err != nil {
					peerDone <- err
					return
				}
				defer raw.Close()
				_ = raw.SetDeadline(time.Now().Add(5 * time.Second))
				if tc.fail == "handshake" {
					_, err = io.Copy(io.Discard, raw)
				} else {
					err = serveNotificationTestSMTP(tls.Server(raw, fixture.TLS), tc.fail, cancel)
				}
				peerDone <- err
			}()
			if tc.fail == "handshake" || tc.fail == "stall" {
				deadlineCtx, stop := context.WithTimeout(ctx, 250*time.Millisecond)
				defer stop()
				ctx = deadlineCtx
			}
			cfg := &config.MailConfig{
				Enable: true, Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port,
				Username: "from@example.test", Password: "private-password",
			}
			sender := notificationTestSender{smtpRoots: roots}
			if got := sender.send(ctx, "email", map[string]any{"touser": "to@example.test"}, cfg); got != tc.want {
				t.Errorf("reason = %q, want %q", got, tc.want)
			}
			if err := <-peerDone; err != nil {
				t.Error(err)
			}
		})
	}
}

func serveNotificationTestSMTP(conn net.Conn, failure string, cancel context.CancelFunc) error {
	reader := bufio.NewReader(conn)
	write := func(reply string) error {
		_, err := io.WriteString(conn, reply+"\r\n")
		return err
	}
	if err := write("220 local.test"); err != nil {
		return err
	}
	for _, exchange := range []struct{ command, reply string }{
		{"EHLO localhost\r\n", "250-local.test\r\n250 AUTH PLAIN"},
		{"AUTH PLAIN " + base64.StdEncoding.EncodeToString([]byte("\x00from@example.test\x00private-password")) + "\r\n", "235 accepted"},
		{"MAIL FROM:<from@example.test>\r\n", "250 accepted"},
		{"RCPT TO:<to@example.test>\r\n", "250 accepted"},
		{"DATA\r\n", "354 send data"},
	} {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		if line != exchange.command {
			return fmt.Errorf("unexpected SMTP command for reply %q", exchange.reply)
		}
		if err := write(exchange.reply); err != nil {
			return err
		}
	}
	var message strings.Builder
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		if line == ".\r\n" {
			break
		}
		message.WriteString(line)
	}
	if !strings.Contains(message.String(), "\r\n\r\n"+notificationTestText+"\r\n") || strings.Contains(message.String(), "private-password") {
		return fmt.Errorf("unexpected SMTP message body")
	}
	switch failure {
	case "reject":
		return write("554 to@example.test private-password")
	case "malformed":
		return write("not an SMTP reply")
	case "oversized":
		_ = write("250 " + strings.Repeat("x", notificationTestSMTPMaxRead))
		return nil
	case "cancel":
		cancel()
		fallthrough
	case "stall":
		_, err := io.Copy(io.Discard, conn)
		return err
	default:
		return write("250 queued")
	}
}

func TestNotificationTestDeliveryInvalidConfigSkipsNetwork(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.NotFoundHandler())
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	port := server.Listener.Addr().(*net.TCPAddr).Port
	sender := notificationTestSender{telegramBase: server.URL, weworkBase: server.URL}
	cfg := &config.MailConfig{
		Enable: true, Host: "127.0.0.1", Port: port,
		Username: "from@example.test", Password: "private-password",
	}
	for _, key := range []string{"touser", "username", "host"} {
		mail := *cfg
		raw := map[string]any{"touser": "to@example.test"}
		switch key {
		case "touser":
			raw[key] = "to@example.test\r\nBcc: hidden@example.test"
		case "username":
			mail.Username += "\r\nBcc: hidden@example.test"
		case "host":
			mail.Host += "\r\n"
		}
		if got := sender.send(context.Background(), "email", raw, &mail); got != "invalid_config" {
			t.Errorf("email %s reason = %q, want invalid_config", key, got)
		}
	}
	for _, token := range []string{"", "a/b", "a%2fb", "a?b", "a#b", "a\\b", "a\r\nb", ".."} {
		if got := sender.send(context.Background(), "telegram", map[string]any{"token": token, "chat_id": 1}, nil); got != "invalid_config" {
			t.Errorf("unsafe token reason = %q, want invalid_config", got)
		}
	}
	for _, chatID := range []any{0, int64(0), "0", "bad", strconv.FormatUint(1<<63, 10), 1.0} {
		if got := sender.send(context.Background(), "telegram", map[string]any{"token": "123:private-token", "chat_id": chatID}, nil); got != "invalid_config" {
			t.Errorf("invalid chat ID reason = %q, want invalid_config", got)
		}
	}
	if got := sender.send(context.Background(), "wework", map[string]any{"corp_id": "corp", "corp_secret": "secret", "agent_id": "1000002"}, nil); got != "invalid_config" {
		t.Errorf("missing WeCom recipients reason = %q, want invalid_config", got)
	}
	if got := connections.Load(); got != 0 {
		t.Errorf("invalid configs opened %d connections", got)
	}
}
