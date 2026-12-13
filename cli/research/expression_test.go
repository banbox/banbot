package research

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestExpressionCompileCommandsWithoutData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "expression.yml")
	body := "schema_version: 1\ntimeframe: 1h\nbindings:\n  kline: {source: kline, timeframe: 1h}\noutputs:\n  momentum: 'cs.zscore(ts.return(kline.close, 3))'\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"validate", "explain"} {
		cmd := expressionRoot()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetArgs([]string{name, "--spec", path})
		if err := cmd.Execute(); err != nil {
			t.Fatal(err)
		}
		var result struct {
			Hash      string
			Warmup    int
			TimeFrame string
		}
		if err := json.Unmarshal(out.Bytes(), &result); err != nil || result.Hash == "" || result.Warmup != 3 || result.TimeFrame != "1h" {
			t.Fatalf("compile output: %s (%v)", out.Bytes(), err)
		}
	}
	for _, invalid := range []string{body + "typo: 1\n", body + "---\n{}\n", strings.ReplaceAll(body, "timeframe:", "frequency:"), strings.Repeat(" ", (1<<20)+1)} {
		if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		cmd := expressionRoot()
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetArgs([]string{"validate", "--spec", path})
		if err := cmd.Execute(); err == nil {
			t.Fatal("invalid standalone spec accepted")
		}
	}
}

func expressionRoot() *cobra.Command {
	root := &cobra.Command{Use: "banbot"}
	AddExpressionCommands(root)
	return root
}
