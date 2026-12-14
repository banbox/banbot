package config

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// Property tests of RedactConfigText over a corpus of real configs and adversarial shapes:
//  1. the output parses (parseable input) as YAML,
//  2. it has exactly the key paths of the input (only values are masked),
//  3. no credential value of the input appears in it,
//  4. ${VAR} placeholders survive,
//  5. redacting twice changes nothing.

// redactOracleSecret is an independent (deliberately simple) rule for the test: which keys hold credentials.
var redactOracleKey = regexp.MustCompile(`(?i)(secret|password|passphrase|pwd|token|api_?key|access_?key|private_?key|webhook|dsn)`)

// redactOracleBlock lists credential blocks by dotted path ("*" is one key).
var redactOracleBlock = []string{"mail", "venues", "accounts.*.prod", "accounts.*.test", "markets.*.options"}

func oracleBlock(path []string) bool {
	for _, b := range redactOracleBlock {
		if len(strings.Split(b, ".")) != len(path) {
			continue
		}
		ok := true
		for i, part := range strings.Split(b, ".") {
			if part != "*" && part != path[i] {
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// keyPaths lists the key paths of a parsed document (list items add "[]", an alias is a leaf "*").
func keyPaths(n *yaml.Node, prefix string, out *[]string) {
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		p := prefix
		if n.Kind == yaml.SequenceNode {
			p += "[]"
		}
		for _, c := range n.Content {
			keyPaths(c, p, out)
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			p := prefix + "/" + n.Content[i].Value
			*out = append(*out, p)
			keyPaths(n.Content[i+1], p, out)
		}
	case yaml.AliasNode:
		*out = append(*out, prefix+"*")
	}
}

func docKeyPaths(t *testing.T, text string) []string {
	t.Helper()
	dec := yaml.NewDecoder(strings.NewReader(text))
	var paths []string
	for i := 0; ; i++ {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if err != nil {
			if err.Error() == "EOF" {
				break
			}
			t.Fatalf("does not parse: %v\n%s", err, text)
		}
		keyPaths(&doc, "", &paths)
	}
	sort.Strings(paths)
	return paths
}

// oracleSecrets collects the credential literals of a parseable document by the oracle rule.
func oracleSecrets(text string) []string {
	var secrets []string
	var walk func(n *yaml.Node, secret bool, path []string)
	add := func(v string) {
		for _, part := range envPlaceholder.Split(v, -1) {
			part = strings.TrimSpace(part)
			if len(part) >= 6 && part != redactedValue {
				secrets = append(secrets, part)
			}
		}
	}
	walk = func(n *yaml.Node, secret bool, path []string) {
		switch n.Kind {
		case yaml.ScalarNode:
			if secret && n.Tag != "!!null" && n.Tag != "!!bool" && n.Tag != "!!int" && n.Tag != "!!float" {
				add(n.Value)
			}
		case yaml.MappingNode:
			for i := 0; i+1 < len(n.Content); i += 2 {
				k := n.Content[i].Value
				child := append(path[:len(path):len(path)], k)
				ks := secret || oracleBlock(child) ||
					redactOracleKey.MatchString(k) && !strings.HasSuffix(k, "_env") && !strings.HasSuffix(k, "_file")
				walk(n.Content[i+1], ks, child)
			}
		default:
			for _, c := range n.Content {
				walk(c, secret, path)
			}
		}
	}
	dec := yaml.NewDecoder(strings.NewReader(text))
	for {
		var doc yaml.Node
		if dec.Decode(&doc) != nil {
			break
		}
		walk(&doc, false, nil)
	}
	return secrets
}

func placeholderNames(text string) []string {
	var names []string
	for _, m := range envPlaceholder.FindAllString(text, -1) {
		name, _, _ := strings.Cut(m[2:len(m)-1], ":-")
		names = append(names, name)
	}
	return names
}

func checkRedactProperties(t *testing.T, name, text string) {
	t.Helper()
	out := RedactConfigText(text)
	// 1+2: parses, same key paths
	if got, want := strings.Join(docKeyPaths(t, out), "\n"), strings.Join(docKeyPaths(t, text), "\n"); got != want {
		t.Errorf("%s: key paths differ\nwant:\n%s\ngot:\n%s\n--- output:\n%s", name, want, got, out)
	}
	// 3: no credential survives
	for _, secret := range oracleSecrets(text) {
		if strings.Contains(out, secret) {
			t.Errorf("%s: output still contains %q:\n%s", name, secret, out)
		}
	}
	// 4: placeholders survive
	for _, ph := range placeholderNames(text) {
		if !strings.Contains(out, "${"+ph) {
			t.Errorf("%s: placeholder ${%s} lost:\n%s", name, ph, out)
		}
	}
	// 5: idempotent
	if again := RedactConfigText(out); again != out {
		t.Errorf("%s: redacting twice changed the text:\n%s\n--- second:\n%s", name, out, again)
	}
}

func redactCorpusFiles(t *testing.T) map[string]string {
	t.Helper()
	var files []string
	for _, pat := range []string{"testdata/upgrade/legacy/*.yml", "testdata/upgrade/legacy/fragments/*.yml",
		"testdata/upgrade/golden/*.yml", "testdata/*.yml", "../doc/config.yml", "../entry/datadir/*.yml", "../docker/bot.yml"} {
		m, _ := filepath.Glob(pat)
		files = append(files, m...)
	}
	if len(files) < 25 {
		t.Fatalf("corpus too small: %d files", len(files))
	}
	out := map[string]string{}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		out[f] = string(raw)
	}
	return out
}

func TestRedactConfigTextPropertiesOnCorpus(t *testing.T) {
	for name, text := range redactCorpusFiles(t) {
		t.Run(name, func(t *testing.T) { checkRedactProperties(t, name, text) })
	}
}

// Every corpus document gets a credential planted in every mapping that already holds a credential block or key,
// so that blocks with several keys (the first key is not special) are exercised.
func TestRedactConfigTextPropertiesOnCorpusWithPlantedSecrets(t *testing.T) {
	planted := "\nmail:\n  host: smtp.planted.test\n  port: 25\n  user: planteduser\n  password: PLANTED-pass-1\n  from: a@planted.test\n" +
		"venues:\n  okx:\n    key: PLANTED-key-2\n    assets: [btc, eth]\n    mode: prod\n  bin:\n    token: PLANTED-token-3\n    name: b\n"
	for name, text := range redactCorpusFiles(t) {
		if strings.Contains(text, "\nmail:") || strings.Contains(text, "\nvenues:") || strings.HasPrefix(text, "mail:") {
			continue
		}
		text = strings.TrimRight(text, "\n") + "\n" + planted
		out := RedactConfigText(text)
		for _, leak := range []string{"PLANTED-pass-1", "PLANTED-key-2", "PLANTED-token-3", "smtp.planted.test", "planteduser"} {
			if strings.Contains(out, leak) {
				t.Errorf("%s: leaked %q", name, leak)
			}
		}
		for _, keep := range []string{"host:", "port:", "user:", "password:", "from:", "okx:", "assets:", "mode:", "bin:", "token:", "name:"} {
			if !strings.Contains(out, keep) {
				t.Errorf("%s: lost key %q", name, keep)
			}
		}
		checkRedactProperties(t, name+"+planted", text)
	}
}

// The block-redaction defect: the second and later keys of a redacted block lost their names.
func TestRedactConfigTextKeepsKeysOfRedactedBlocks(t *testing.T) {
	in := "mail:\n  host: h.test\n  port: 25\n  user: u\n  password: pw-secret\nvenues:\n  okx:\n    a: 1\n    b: two\n    c: [x, y]\n"
	out := RedactConfigText(in)
	want := "mail:\n  host: <redacted>\n  port: <redacted>\n  user: <redacted>\n  password: <redacted>\nvenues:\n  okx:\n    a: <redacted>\n    b: <redacted>\n    c: [<redacted>, <redacted>]\n"
	if out != want {
		t.Errorf("got:\n%s\nwant:\n%s", out, want)
	}
	checkRedactProperties(t, "block", in)
}

var redactAdversarial = map[string]string{
	"anchors": `base: &b
  api_key: ANCHOR-key-1
  name: n
other:
  <<: *b
  extra: 1
accounts:
  a:
    prod: &p
      api_key: ANCHOR-key-2
      api_secret: ANCHOR-sec-3
      uid: u1
    test: *p
`,
	"alias to secret from plain key": `shared: &s ALIAS-secret-9
cfg:
  password: *s
`,
	"block scalars": `database:
  url: |
    postgres://u:BLOCK-pw-1@h/db
    second line
note: |
  keep this text
accounts:
  a:
    prod:
      api_key: >-
        FOLDED-key-2
        more FOLDED-key-3
      second: |
        LIT-secret-4
`,
	"multiline plain and quoted": `my_token: "quoted
  continues QUOTED-tok-1"
my_password: plain
  continues PLAIN-pw-2
`,
	"flow style": `venues: {okx: {key: FLOW-key-1, secret: FLOW-sec-2, assets: [btc]}, bin: {x: 1}}
cfg: {api_key: FLOW-key-3, plain: ok, nested: {password: FLOW-pw-4}}
list: [{token: FLOW-tok-5, a: 1}, {b: 2}]
`,
	"list of maps": `api_server:
  users:
    - name: root
      pwd: LIST-pwd-1
      roles: [a, b]
    - name: ops
      pwd: LIST-pwd-2
rpc_channels:
  - not-a-map
accounts:
  a:
    rpc_channels:
      tg: {type: telegram, token: LIST-tok-3, chat_id: "-1009999"}
`,
	"comments": `# top comment
mail:
  # host comment
  host: h.test   # trailing note
  password: cp-secret-1 # old: CMT-old-2
  # password: COMMENTED-pw-3
  # api_key: COMMENTED-key-4
other: 1
# tail comment
`,
	"multi document": "a: 1\napi_key: DOC1-key-1\n---\nmail:\n  password: DOC2-pw-2\n  host: h\n---\nvenues: {x: {token: DOC3-tok-3}}\n",
	"json":           `{"mail": {"host": "h.test", "password": "JSON-pw-1", "port": 25}, "api_key": "JSON-key-2", "list": [1, 2]}`,
	"quoted keys":    "\"mail\":\n  'host': h\n  \"password\": QK-pw-1\n  'user': QK-user-2\n\"api_key\": QK-key-3\n",
	"placeholders": `mail:
  host: ${MAIL_HOST}
  password: ${MAIL_PW}
  user: ${MAIL_USER:-fallbackuser}
  from: pre-${FROM_PW}-post
api_key: ${API_KEY}
token: ${TOKEN:-DEFAULT-tok-1}
`,
	"empty and null": "mail:\n  host:\n  password: ''\n  user: ~\n  port: null\napi_key:\nsecret: \"\"\n",
	"types":          "mail:\n  port: 587\n  tls: true\n  timeout: 1.5\n  password: 12345678\n  tags: !!str 42\n  bin: !!binary U0VDUkVU\n",
	"complex keys":   "? [a, b]\n: 1\n? {x: y}\n: 2\nmail:\n  ? host\n  : h\n  password: CK-pw-1\n",
	"userinfo in plain values": `a: postgres://root:USERINFO-pw-1@h:5432/db
b: [mysql://u:USERINFO-pw-2@h/x]
c: https://example.test/path
`,
	"unknown sections": `custom_section:
  my_service_token: UNK-tok-1
  nested:
    - password: [UNK-a-2, UNK-b-3]
      access_key_id: UNK-akid-4
    - {client_secret_value: UNK-cs-5}
  webhook_target: https://hooks.example.test/T000/B000/XXXX
`,
	"deep secret map": "cfg:\n  password:\n    inner1: DEEP-one-1\n    inner2:\n      - DEEP-two-2\n      - k: DEEP-three-3\n    inner3: DEEP-four-4\n",
	"crlf":            "mail:\r\n  host: h.test\r\n  password: CRLF-pw-1\r\n  user: CRLF-user-2\r\n",
	"tabs in values":  "mail:\n  host: \"a\tb\"\n  password: \"TAB\tsecret-1\"\n  user: x\n",
	"merge into block": `defaults: &d
  host: dh.test
  user: du
mail:
  <<: *d
  password: MERGE-pw-1
`,
	"key named like block": "mail_note: keep\nvenue: keep2\nvenues_x: {a: 1}\nmarkets:\n  spot:\n    options:\n      one: OPT-one-1\n      two: OPT-two-2\n    quote: USDT\n",
}

func TestRedactConfigTextPropertiesOnAdversarialShapes(t *testing.T) {
	for name, text := range redactAdversarial {
		t.Run(name, func(t *testing.T) { checkRedactProperties(t, name, text) })
	}
}

// Text that is not valid YAML fails closed: every credential line and everything nested below a credential key or
// block is masked, key names stay, and the text is never returned as is.
func TestRedactConfigTextInvalidYAMLFailsClosed(t *testing.T) {
	cases := map[string]struct {
		in    string
		leaks []string
		keeps []string
	}{
		"tab indent and unterminated flow": {
			in:    "database:\n  url: postgres://u:BAD-pw-1@h/db\n\tbad: [unterminated\napi_key: BAD-key-2\nnote: ok\n",
			leaks: []string{"BAD-pw-1", "BAD-key-2"}, keeps: []string{"note: ok", "database:", "url:", "api_key:"},
		},
		"credential block with several keys": {
			in:    "mail:\n  host: bad.host\n  port: 25\n  password: BAD-pw-1\n  user: BAD-user-2\n  : :\nname: keep\n  broken: [\n",
			leaks: []string{"bad.host", "BAD-pw-1", "BAD-user-2"}, keeps: []string{"mail:", "host:", "port:", "password:", "user:", "name: keep"},
		},
		"nested list below a credential key": {
			in:    "venues:\n  okx:\n    key: BAD-key-1\n    items:\n      - BAD-item-2\n      - sub: BAD-item-3\n  bad: [ {\nnote: ok\n",
			leaks: []string{"BAD-key-1", "BAD-item-2", "BAD-item-3"}, keeps: []string{"okx:", "key:", "items:", "sub:", "note: ok"},
		},
		"block scalar below a secret key": {
			in:    "accounts:\n  a:\n    prod:\n      api_key: |\n        BAD-line-1\n        BAD-line-2\n    x: [\nnote: ok\n",
			leaks: []string{"BAD-line-1", "BAD-line-2"}, keeps: []string{"api_key:", "note: ok"},
		},
		"flow credentials and comments": {
			in:    "cfg: {api_key: BAD-key-1, plain: ok}\n# password: BAD-pw-2\nx: [\nlist:\n  - {token: BAD-tok-3}\n  - mysql://u:BAD-pw-4@h/x\n",
			leaks: []string{"BAD-key-1", "BAD-pw-2", "BAD-tok-3", "BAD-pw-4"}, keeps: []string{"plain: ok"},
		},
		"placeholders kept": {
			in:    "mail:\n  password: ${MAIL_PW}\n  host: bad.host\nx: [\n",
			leaks: []string{"bad.host"}, keeps: []string{"${MAIL_PW}"},
		},
		"crlf": {
			in:    "mail:\r\n  password: BAD-pw-1\r\n  x: [\r\n",
			leaks: []string{"BAD-pw-1"}, keeps: []string{"password:"},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if err := yaml.Unmarshal([]byte(c.in), new(yaml.Node)); err == nil {
				t.Fatal("case must not be valid YAML")
			}
			out := RedactConfigText(c.in)
			if out == c.in {
				t.Fatal("input returned unredacted")
			}
			for _, leak := range c.leaks {
				if strings.Contains(out, leak) {
					t.Errorf("leaked %q:\n%s", leak, out)
				}
			}
			for _, keep := range c.keeps {
				if !strings.Contains(out, keep) {
					t.Errorf("lost %q:\n%s", keep, out)
				}
			}
			// a masked document may parse now (the YAML pass normalises line endings)
			if again := RedactConfigText(out); strings.ReplaceAll(again, "\r", "") != strings.ReplaceAll(out, "\r", "") {
				t.Errorf("not idempotent:\n%s\n---\n%s", out, again)
			}
		})
	}
	// a document of comments only is still scanned
	if out := RedactConfigText("# api_key: ONLY-comment-1\n"); strings.Contains(out, "ONLY-comment-1") {
		t.Errorf("comment-only document leaked: %q", out)
	}
}
