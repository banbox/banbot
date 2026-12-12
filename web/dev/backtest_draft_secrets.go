package dev

import (
	"crypto/rand"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/setup"

	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

const (
	backtestDraftMarker = "<backtest-secret:"
	backtestDraftTTL    = time.Hour
	backtestDraftLimit  = 64
	backtestDraftBytes  = 1 << 20
)

type backtestDraftEntry struct {
	expires time.Time
	secrets map[string]optimizeDraftSecret
}

type backtestDraftSecrets struct {
	mu      sync.Mutex
	entries map[string]backtestDraftEntry
}

func (cache *backtestDraftSecrets) redact(raw []byte) ([]byte, any, error) {
	prefix := backtestDraftMarker + rand.Text() + ":"
	draft, secrets, err := redactResearchDraft(raw, prefix, func(node *yaml.Node, path, key string) bool {
		return sensitiveOptimizeField(node, path, key) || (node.Tag != "!!null" && setup.SensitiveKey(key))
	})
	if err != nil {
		return nil, nil, fiber.NewError(fiber.StatusUnprocessableEntity, "invalid backtest draft configuration")
	}
	if len(secrets) == 0 {
		return raw, report.ConfigFingerprint(string(raw)), nil
	}
	if len(raw) > backtestDraftBytes {
		return nil, nil, fiber.NewError(fiber.StatusRequestEntityTooLarge, "backtest draft configuration exceeds 1 MiB")
	}
	cache.remember(prefix, secrets, time.Now())
	publicConfig := strings.ReplaceAll(string(draft), prefix, optimizeDraftRedaction)
	return draft, report.ConfigFingerprint(publicConfig), nil
}

func (cache *backtestDraftSecrets) remember(prefix string, secrets map[string]optimizeDraftSecret, now time.Time) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.entries == nil {
		cache.entries = make(map[string]backtestDraftEntry)
	}
	var oldest string
	for key, entry := range cache.entries {
		if !entry.expires.After(now) {
			delete(cache.entries, key)
		} else if oldest == "" || entry.expires.Before(cache.entries[oldest].expires) {
			oldest = key
		}
	}
	if len(cache.entries) >= backtestDraftLimit {
		delete(cache.entries, oldest)
	}
	cache.entries[prefix] = backtestDraftEntry{expires: now.Add(backtestDraftTTL), secrets: secrets}
}

func (cache *backtestDraftSecrets) resolve(sameOrigin bool, configs map[string]string, paths []string) (bool, error) {
	hasReference := false
	for _, raw := range configs {
		hasReference = hasReference || strings.Contains(raw, backtestDraftMarker)
	}
	if !hasReference {
		return false, nil
	}
	if !sameOrigin {
		return false, fiber.ErrForbidden
	}
	const path = "@config.yml"
	if len(configs) != 1 || configs[path] == "" || (len(paths) != 0 && !slices.Equal(paths, []string{path})) {
		return false, fiber.NewError(fiber.StatusBadRequest, "a backtest draft requires one inline config")
	}
	invalid := fiber.NewError(fiber.StatusBadRequest, "invalid backtest draft YAML")
	var fields map[string]any
	if err := yaml.Unmarshal([]byte(configs[path]), &fields); err != nil || len(fields) == 0 {
		return false, invalid
	}
	var doc yaml.Node
	if err := doc.Encode(fields); err != nil {
		return false, invalid
	}
	var prefix string
	var entry backtestDraftEntry
	err := walkOptimizeDraft(&doc, "", "", func(node *yaml.Node, location, _ string) (bool, error) {
		if node.Kind != yaml.ScalarNode || !strings.HasPrefix(node.Value, backtestDraftMarker) {
			return false, nil
		}
		id, _, _ := strings.Cut(strings.TrimPrefix(node.Value, backtestDraftMarker), ":")
		key := backtestDraftMarker + id + ":"
		if prefix == "" {
			prefix = key
			cache.mu.Lock()
			entry = cache.entries[key]
			cache.mu.Unlock()
			if !entry.expires.After(time.Now()) {
				return false, fiber.NewError(fiber.StatusBadRequest, "backtest draft credentials are unavailable. Reload the draft.")
			}
		}
		secret, ok := entry.secrets[node.Value]
		if key != prefix || !ok || secret.path != location {
			return false, fiber.NewError(fiber.StatusBadRequest, "a credential placeholder has an invalid location")
		}
		*node = secret.value
		return true, nil
	})
	if err != nil || prefix == "" {
		return false, err
	}
	restored, err := yaml.Marshal(&doc)
	if err != nil {
		return false, invalid
	}
	configs[path] = string(restored)
	return true, nil
}

func backtestDraftSubmitError(err error) error {
	var failure *fiber.Error
	if errors.As(err, &failure) && failure.Code < 500 {
		return fiber.NewError(failure.Code, "backtest draft failed validation")
	}
	return fiber.NewError(fiber.StatusBadRequest, "could not submit backtest draft")
}
