package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
)

// credentialFields maps the banexg Credential field names (the vocabulary of a venue descriptor's `Creds`) to
// the keys of a credential block, in the order they are reported.
var credentialFields = []struct{ field, key string }{
	{"ApiKey", "api_key"}, {"Secret", "api_secret"}, {"Password", "password"}, {"UID", "uid"}, {"Token", "token"},
}

// credentialKeys are the keys of an `accounts.<name>.prod|test` block.
var credentialKeys = KnownKeys(ApiSecretConfig{})

// credentialOptions are the account options the credential fields own; `extra` may not set them.
var credentialOptions = []string{banexg.OptApiKey, banexg.OptApiSecret, banexg.OptPassword, banexg.OptUID,
	banexg.OptToken, banexg.OptNoTrade}

const redactedValue = "<redacted>"

// Empty reports whether the block carries no credential at all (nil included).
func (s *ApiSecretConfig) Empty() bool {
	return s == nil || (s.APIKey == "" && s.APISecret == "" && s.Password == "" && s.UID == "" && s.Token == "" &&
		len(s.Extra) == 0)
}

// Clone returns an independent copy (nil for nil).
func (s *ApiSecretConfig) Clone() *ApiSecretConfig {
	if s == nil {
		return nil
	}
	return cloneConfigValue(s).(*ApiSecretConfig)
}

// Options returns the banexg account options of the block (one entry of banexg.OptAccCreds): the key, secret and
// password always, the uid and token when set, and every `extra` entry under its CamelCase key. An extra can not
// replace a credential field. The result is a fresh map, never nil.
func (s *ApiSecretConfig) Options() map[string]interface{} {
	if s == nil {
		s = &ApiSecretConfig{}
	}
	res := make(map[string]interface{}, len(s.Extra)+5)
	for key, value := range s.Extra {
		if key = textx.SnakeToCamel(key); !reservedCredentialOption(key) {
			res[key] = cloneConfigValue(value)
		}
	}
	res[banexg.OptApiKey], res[banexg.OptApiSecret], res[banexg.OptPassword] = s.APIKey, s.APISecret, s.Password
	if s.UID != "" {
		res[banexg.OptUID] = s.UID
	}
	if s.Token != "" {
		res[banexg.OptToken] = s.Token
	}
	return res
}

// SecretValues lists the non-empty secret strings of the block (everything but the uid, including the string
// values nested in `extra`), for scrubbing venue messages before they are logged or returned.
func (s *ApiSecretConfig) SecretValues() []string {
	if s == nil {
		return nil
	}
	var res []string
	add := func(text string) {
		if text != "" && !slices.Contains(res, text) {
			res = append(res, text)
		}
	}
	add(s.APIKey)
	add(s.APISecret)
	add(s.Password)
	add(s.Token)
	var walk func(value any)
	walk = func(value any) {
		switch item := value.(type) {
		case nil, bool:
		case string:
			add(item)
		case map[string]interface{}:
			for _, key := range slices.Sorted(maps.Keys(item)) {
				walk(item[key])
			}
		case []interface{}:
			for _, child := range item {
				walk(child)
			}
		default:
			add(fmt.Sprint(item))
		}
	}
	walk(s.Extra)
	return res
}

func (s *ApiSecretConfig) field(name string) string {
	switch name {
	case "ApiKey":
		return s.APIKey
	case "Secret":
		return s.APISecret
	case "Password":
		return s.Password
	case "UID":
		return s.UID
	case "Token":
		return s.Token
	}
	return ""
}

func reservedCredentialOption(key string) bool {
	return slices.ContainsFunc(credentialOptions, func(opt string) bool { return strings.EqualFold(opt, key) })
}

func credentialKey(field string) string {
	for _, item := range credentialFields {
		if item.field == field {
			return item.key
		}
	}
	return field
}

type venueCreds struct {
	required []string
	err      error
}

// venueCredsCache memoises the descriptor of each venue; the venue names are the process-global bex registry's.
var venueCredsCache = registry.New[string, *venueCreds]("venue credential fields")

// describeVenueCreds is bex.Describe reduced to the required credential fields; tests replace it.
var describeVenueCreds = func(venue string) ([]string, error) {
	desc, err := bex.Describe(venue)
	if err != nil {
		return nil, fmt.Errorf("%s", err.Short())
	}
	return slices.Clone(desc.Creds), nil
}

// requiredCredentials returns the credential fields the venue descriptor requires ("A|B": one of them). The
// descriptor is read once per venue: describing a venue instantiates it (offline).
func requiredCredentials(venue string) ([]string, error) {
	item, _ := venueCredsCache.GetOrCreate(venue, func() *venueCreds {
		item := &venueCreds{}
		if !venueKnown(venue) {
			item.err = fmt.Errorf("unknown venue %q", venue)
		} else if item.required, item.err = describeVenueCreds(venue); item.err != nil {
			item.err = fmt.Errorf("describe venue %s: %w", venue, item.err)
		}
		return item
	})
	return item.required, item.err
}

// RequiredCredentialKeys lists the credential fields a venue requires as their YAML keys of an account's secret
// block (api_key, api_secret, ...); an entry "a|b" is satisfied by either. The facts are the venue descriptor's.
func RequiredCredentialKeys(venue string) ([]string, error) {
	required, err := requiredCredentials(venue)
	if err != nil {
		return nil, err
	}
	keys := make([]string, len(required))
	for i, entry := range required {
		names := strings.Split(entry, "|")
		for j, name := range names {
			names[j] = credentialKey(name)
		}
		keys[i] = strings.Join(names, "|")
	}
	return keys, nil
}

// CheckCredentials reports whether secret carries every credential field the venue's descriptor requires
// (bex.Describe(venue).Creds; an entry "A|B" is satisfied by either). The error names the missing fields by their
// YAML keys. Fields the descriptor does not list are optional and not checked. An unregistered venue is an error.
func CheckCredentials(venue string, secret *ApiSecretConfig) error {
	required, err := requiredCredentials(venue)
	if err != nil {
		return err
	}
	if secret == nil {
		secret = &ApiSecretConfig{}
	}
	var missing []string
	for _, entry := range required {
		names := strings.Split(entry, "|")
		if slices.ContainsFunc(names, func(name string) bool { return secret.field(name) != "" }) {
			continue
		}
		for i, name := range names {
			names[i] = credentialKey(name)
		}
		missing = append(missing, strings.Join(names, " or "))
	}
	// report in the order of the credential block, not of the descriptor
	slices.SortStableFunc(missing, func(a, b string) int {
		return slices.Index(credentialKeys, strings.Split(a, " ")[0]) - slices.Index(credentialKeys, strings.Split(b, " ")[0])
	})
	switch len(missing) {
	case 0:
		return nil
	case 1:
		return invalidf("venue %s requires credential %s", venue, missing[0])
	}
	return invalidf("venue %s requires credentials %s", venue, strings.Join(missing, ", "))
}

// checkCredentials validates the credential blocks of an account bound to a venue. An empty block is legal (paper
// and dry-run accounts, data-only use).
func (a *AccountConfig) checkCredentials(path string) error {
	blocks := []struct {
		key    string
		secret *ApiSecretConfig
	}{{"prod", a.Prod}, {"test", a.Test}}
	for _, block := range blocks {
		if block.secret.Empty() {
			continue
		}
		for _, key := range slices.Sorted(maps.Keys(block.secret.Extra)) {
			if reservedCredentialOption(textx.SnakeToCamel(key)) {
				return invalidf("%s.%s.extra.%s: this is a credential field of the block, not an extra", path, block.key, key)
			}
		}
		if a.Venue == "" {
			continue
		}
		if err := CheckCredentials(a.Venue, block.secret); err != nil {
			return invalidf("%s.%s: %w", path, block.key, err)
		}
	}
	return nil
}

// normalizeCredentialLayer checks the shape of one `accounts.<name>.prod|test` block of a configuration layer: a
// misspelt key (`api_keyy`) must not silently leave the account without that credential. Scalar credential values
// (a numeric `uid`) become strings. Keys under `extra` are free-form.
func normalizeCredentialLayer(path string, value any) error {
	if value == nil {
		return nil
	}
	block, ok := value.(map[string]any)
	if !ok {
		return invalidf("%s must be a mapping", path)
	}
	for _, key := range slices.Sorted(maps.Keys(block)) {
		if !slices.Contains(credentialKeys, key) {
			return invalidf("%s.%s is not a credential key (known: %s)", path, key, strings.Join(credentialKeys, ", "))
		}
		if key == "extra" {
			if _, ok := block[key].(map[string]any); !ok && block[key] != nil {
				return invalidf("%s.extra must be a mapping", path)
			}
			continue
		}
		switch item := block[key].(type) {
		case nil, string:
		case int, int64, uint64:
			block[key] = fmt.Sprint(item)
		default:
			return invalidf("%s.%s must be a string", path, key)
		}
	}
	return nil
}

// redactAccountCredentials masks the credential blocks of an `accounts` mapping in place: every field but `uid`,
// and every value under `extra` whatever its key.
func redactAccountCredentials(accounts any) {
	items, _ := accounts.(map[string]any)
	for _, raw := range items {
		account, _ := raw.(map[string]any)
		for _, env := range []string{"prod", "test"} {
			block, ok := account[env].(map[string]any)
			if !ok {
				if _, exists := account[env]; exists && account[env] != nil {
					account[env] = redactedValue
				}
				continue
			}
			for key, value := range block {
				if key == "uid" {
					continue
				}
				if extra, ok := value.(map[string]any); ok && key == "extra" {
					for name := range extra {
						extra[name] = redactedValue
					}
					continue
				}
				block[key] = redactedValue
			}
		}
	}
}
