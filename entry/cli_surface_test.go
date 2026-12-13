package entry

import (
	"bytes"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// cliSurface renders the observable command-line surface: for every command its path, aliases, short help,
// positional-argument rule and flag set (name, shorthand, type, default, hidden, usage), preceded by the
// literal `banbot --help` output.
func cliSurface(t *testing.T) string {
	t.Helper()
	root := NewRootCommand()
	var out strings.Builder
	var help bytes.Buffer
	root.SetOut(&help)
	root.SetErr(&help)
	root.SetArgs([]string{"--help"})
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	out.WriteString("# banbot --help\n" + help.String() + "\n")
	var walk func(command *cobra.Command)
	walk = func(command *cobra.Command) {
		fmt.Fprintf(&out, "## %s\n", command.CommandPath())
		fmt.Fprintf(&out, "use=%q short=%q aliases=%v hidden=%v runnable=%v\n", command.Use, command.Short, command.Aliases, command.Hidden, command.Runnable())
		if command.Long != "" || command.Example != "" {
			fmt.Fprintf(&out, "long=%q example=%q\n", command.Long, command.Example)
		}
		if command.Args != nil {
			fmt.Fprintf(&out, "args=%s\n", argsRule(command))
		}
		var lines []string
		command.LocalFlags().VisitAll(func(flag *pflag.Flag) {
			lines = append(lines, fmt.Sprintf("  --%s short=%q type=%s default=%q hidden=%v noopt=%q usage=%q",
				flag.Name, flag.Shorthand, flag.Value.Type(), flag.DefValue, flag.Hidden, flag.NoOptDefVal, flag.Usage))
		})
		sort.Strings(lines)
		for _, line := range lines {
			out.WriteString(line + "\n")
		}
		subs := command.Commands()
		sort.Slice(subs, func(i, j int) bool { return subs[i].Name() < subs[j].Name() })
		for _, sub := range subs {
			walk(sub)
		}
	}
	walk(root)
	return out.String()
}

// argsRule probes the positional-argument validator with 0, 1, 2 and 3 arguments.
func argsRule(command *cobra.Command) string {
	var verdict []string
	for n := 0; n <= 3; n++ {
		if command.Args(command, make([]string, n)) == nil {
			verdict = append(verdict, "ok")
		} else {
			verdict = append(verdict, "no")
		}
	}
	return strings.Join(verdict, ",")
}

func TestCLISurfaceGolden(t *testing.T) {
	got := cliSurface(t)
	path := "testdata/cli_surface.golden"
	if os.Getenv("UPDATE_CLI_GOLDEN") == "1" {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != got {
		t.Fatalf("CLI surface changed; diff against %s (UPDATE_CLI_GOLDEN=1 regenerates)\n%s", path, firstSurfaceDiff(string(want), got))
	}
}

func firstSurfaceDiff(want, got string) string {
	wl, gl := strings.Split(want, "\n"), strings.Split(got, "\n")
	for i := 0; i < len(wl) || i < len(gl); i++ {
		var w, g string
		if i < len(wl) {
			w = wl[i]
		}
		if i < len(gl) {
			g = gl[i]
		}
		if w != g {
			return fmt.Sprintf("line %d\n- %s\n+ %s", i+1, w, g)
		}
	}
	return ""
}
