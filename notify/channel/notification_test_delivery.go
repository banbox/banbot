package channel

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/mail"
	"net/smtp"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
)

const (
	notificationTestText        = "Banbot notification test"
	notificationTestHTTPMaxBody = 64 << 10
	notificationTestSMTPMaxRead = 256 << 10
)

// Overrides are private test fixtures. Endpoints and roots never come from channel settings.
type notificationTestSender struct {
	telegramBase string
	weworkBase   string
	smtpRoots    *x509.CertPool
}

func (s notificationTestSender) send(ctx context.Context, channelType string, raw map[string]any, mail *config.MailConfig) string {
	switch channelType {
	case "email":
		return s.sendEmail(ctx, raw, mail)
	case "wework":
		return s.sendWeWork(ctx, raw)
	case "telegram":
		return s.sendTelegram(ctx, raw)
	default:
		return "invalid_config"
	}
}

func (s notificationTestSender) sendTelegram(ctx context.Context, raw map[string]any) string {
	token, _ := raw["token"].(string)
	var chatID int64
	switch value := raw["chat_id"].(type) {
	case int:
		chatID = int64(value)
	case int64:
		chatID = value
	case string:
		id, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return "invalid_config"
		}
		chatID = id
	}
	// Telegram tokens use ASCII letters, digits, colon, hyphen, and underscore.
	if token == "" || strings.Trim(token, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789:_-") != "" || chatID == 0 {
		return "invalid_config"
	}

	var proxy *url.URL
	if value, ok := raw["proxy"]; ok && value != nil {
		proxyURL, ok := value.(string)
		if !ok {
			return "invalid_config"
		}
		if proxyURL != "" {
			parsed, err := url.Parse(proxyURL)
			if err != nil || parsed.Hostname() == "" {
				return "invalid_config"
			}
			switch parsed.Scheme {
			case "http", "https", "socks5", "socks5h":
				proxy = parsed
			default:
				return "invalid_config"
			}
		}
	}

	base := s.telegramBase
	if base == "" {
		base = "https://api.telegram.org"
	}
	var reply struct {
		OK *bool `json:"ok"`
	}
	body := map[string]any{"chat_id": chatID, "text": notificationTestText}
	if reason := notificationTestJSON(ctx, proxy, http.MethodPost, base+"/bot"+token+"/sendMessage", body, &reply); reason != "" {
		return reason
	}
	if reply.OK == nil {
		return "invalid_response"
	}
	if !*reply.OK {
		return "provider_rejected"
	}
	return ""
}

func (s notificationTestSender) sendWeWork(ctx context.Context, raw map[string]any) string {
	corpID, _ := raw["corp_id"].(string)
	corpSecret, _ := raw["corp_secret"].(string)
	agentID, _ := raw["agent_id"].(string)
	toUser, _ := raw["touser"].(string)
	toParty, _ := raw["toparty"].(string)
	toTag, _ := raw["totag"].(string)
	if strings.TrimSpace(corpID) == "" || strings.TrimSpace(corpSecret) == "" || strings.TrimSpace(agentID) == "" ||
		strings.TrimSpace(toUser) == "" && strings.TrimSpace(toParty) == "" && strings.TrimSpace(toTag) == "" {
		return "invalid_config"
	}
	base := s.weworkBase
	if base == "" {
		base = urlBase
	}
	query := url.Values{"corpid": {corpID}, "corpsecret": {corpSecret}}
	var tokenReply struct {
		ErrCode     *int   `json:"errcode"`
		AccessToken string `json:"access_token"`
	}
	if reason := notificationTestJSON(ctx, nil, http.MethodGet, base+"/cgi-bin/gettoken?"+query.Encode(), nil, &tokenReply); reason != "" {
		return reason
	}
	if tokenReply.ErrCode == nil {
		return "invalid_response"
	}
	if *tokenReply.ErrCode != 0 {
		return "provider_rejected"
	}
	if strings.TrimSpace(tokenReply.AccessToken) == "" {
		return "invalid_response"
	}

	body := map[string]any{
		"touser": toUser, "toparty": toParty, "totag": toTag,
		"agentid": agentID, "msgtype": "text", "text": map[string]string{"content": notificationTestText},
	}
	query = url.Values{"access_token": {tokenReply.AccessToken}}
	var reply struct {
		ErrCode        *int   `json:"errcode"`
		InvalidUser    string `json:"invaliduser"`
		InvalidParty   string `json:"invalidparty"`
		InvalidTag     string `json:"invalidtag"`
		UnlicensedUser string `json:"unlicenseduser"`
	}
	if reason := notificationTestJSON(ctx, nil, http.MethodPost, base+"/cgi-bin/message/send?"+query.Encode(), body, &reply); reason != "" {
		return reason
	}
	if reply.ErrCode == nil {
		return "invalid_response"
	}
	if *reply.ErrCode != 0 {
		return "provider_rejected"
	}
	if reply.InvalidUser != "" || reply.InvalidParty != "" || reply.InvalidTag != "" || reply.UnlicensedUser != "" {
		return "partial_delivery"
	}
	return ""
}

func notificationTestJSON(ctx context.Context, proxy *url.URL, method, endpoint string, body map[string]any, reply any) string {
	var requestBody io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return "invalid_config"
		}
		requestBody = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, requestBody)
	if err != nil {
		return "invalid_config"
	}
	if requestBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	// A fresh connection per request avoids transport retries on stale connections.
	transport := &http.Transport{
		DisableKeepAlives:      true,
		MaxResponseHeaderBytes: notificationTestHTTPMaxBody,
	}
	if proxy != nil {
		transport.Proxy = http.ProxyURL(proxy)
	}
	client := http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	res, err := client.Do(req)
	if err != nil {
		return notificationTestNetworkReason(ctx, err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return "provider_rejected"
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, notificationTestHTTPMaxBody+1))
	if err != nil {
		return notificationTestNetworkReason(ctx, err)
	}
	if len(data) > notificationTestHTTPMaxBody || json.Unmarshal(data, reply) != nil {
		return "invalid_response"
	}
	return ""
}

func (s notificationTestSender) sendEmail(ctx context.Context, raw map[string]any, cfg *config.MailConfig) string {
	to, _ := raw["touser"].(string)
	if cfg == nil || !cfg.Enable || cfg.Port < 1 || cfg.Port > 65535 || cfg.Host == "" ||
		strings.ContainsAny(cfg.Host, " \t\r\n\x00/\\[]@") || cfg.Password == "" ||
		!notificationTestMailbox(cfg.Username) || !notificationTestMailbox(to) {
		return "invalid_config"
	}

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)))
	if err != nil {
		return notificationTestNetworkReason(ctx, err)
	}
	defer conn.Close()
	// SMTP has no context-aware operations. Close the underlying connection on cancellation.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	limited := &notificationTestSMTPConn{Conn: conn, remaining: notificationTestSMTPMaxRead}
	tlsConn := tls.Client(limited, &tls.Config{ServerName: cfg.Host, RootCAs: s.smtpRoots})
	if err = tlsConn.HandshakeContext(ctx); err != nil {
		return notificationTestNetworkReason(ctx, err)
	}
	client, err := smtp.NewClient(tlsConn, cfg.Host)
	if err != nil {
		return notificationTestSMTPReason(ctx, err)
	}
	if err = client.Auth(smtp.PlainAuth("", cfg.Username, cfg.Password, cfg.Host)); err != nil {
		return notificationTestSMTPReason(ctx, err)
	}
	if err = client.Mail(cfg.Username); err != nil {
		return notificationTestSMTPReason(ctx, err)
	}
	if err = client.Rcpt(to); err != nil {
		return notificationTestSMTPReason(ctx, err)
	}
	writer, err := client.Data()
	if err != nil {
		return notificationTestSMTPReason(ctx, err)
	}
	msg := "From: " + cfg.Username + "\r\nTo: " + to + "\r\nSubject: " + notificationTestText +
		"\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n" + notificationTestText + "\r\n"
	if _, err = io.WriteString(writer, msg); err != nil {
		return notificationTestSMTPReason(ctx, err)
	}
	if err = writer.Close(); err != nil {
		return notificationTestSMTPReason(ctx, err)
	}
	// The SMTP parser can accept a partial line when a read fails after a reply code.
	if limited.remaining == 0 {
		return "invalid_response"
	}
	return ""
}

func notificationTestMailbox(value string) bool {
	if strings.ContainsAny(value, "\r\n\x00<>") {
		return false
	}
	address, err := mail.ParseAddress(value)
	return err == nil && address.Address == value
}

var errNotificationTestSMTPReadLimit = errors.New("SMTP response limit exceeded")

type notificationTestSMTPConn struct {
	net.Conn
	remaining int
}

func (c *notificationTestSMTPConn) Read(p []byte) (int, error) {
	if c.remaining == 0 {
		return 0, errNotificationTestSMTPReadLimit
	}
	n, err := c.Conn.Read(p[:min(len(p), c.remaining)])
	c.remaining -= n
	return n, err
}

func notificationTestSMTPReason(ctx context.Context, err error) string {
	var reply *textproto.Error
	if errors.As(err, &reply) {
		if reply.Code >= 400 && reply.Code < 600 {
			return "provider_rejected"
		}
		return "invalid_response"
	}
	var protocol textproto.ProtocolError
	if errors.As(err, &protocol) {
		return "invalid_response"
	}
	return notificationTestNetworkReason(ctx, err)
}

func notificationTestNetworkReason(ctx context.Context, err error) string {
	var timeout net.Error
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout() {
		return "timeout"
	}
	if errors.Is(err, errNotificationTestSMTPReadLimit) {
		return "invalid_response"
	}
	return "connection_failed"
}
