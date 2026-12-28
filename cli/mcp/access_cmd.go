package mcp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/spf13/cobra"
)

// workspaceFlags select the configuration the robot loads.
type workspaceFlags struct {
	cmdkit.EnvFlag
	dataDir string
	configs []string
}

func (f *workspaceFlags) bind(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.dataDir, "datadir", "", "data directory (defaults to BanDataDir)")
	cmd.Flags().StringArrayVar(&f.configs, "config", nil, "extra config path the robot is started with; may be repeated")
	f.EnvFlag.Bind(cmd.Flags())
}

func (f *workspaceFlags) load() (config.LoadOptions, error) {
	dir := config.ResolveDataDir(f.dataDir)
	if dir == "" {
		return config.LoadOptions{}, fmt.Errorf("--datadir or the BanDataDir environment variable is required")
	}
	return config.LoadOptions{DataDir: dir, Configs: config.ArrString(slices.Clone(f.configs)), Env: f.Env()}, nil
}

type accessLiveResult struct {
	URL        string `json:"url"`
	Running    bool   `json:"running"`     // the public ping answered
	MCPMounted bool   `json:"mcp_mounted"` // the public pairing exchange of MCP exists
}

// checkLive asks a running robot what it shows without credentials: the public ping, and whether the pairing
// exchange, mounted only with MCP, exists. The empty exchange request holds no code, so it redeems nothing.
func checkLive(ctx context.Context, base string) (*accessLiveResult, error) {
	base, err := pairing.ValidBaseURL(base)
	if err != nil {
		return nil, fmt.Errorf("--url: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	do := func(method, path, body string) (int, string, error) {
		req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(body))
		if err != nil {
			return 0, "", err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return resp.StatusCode, string(raw), nil
	}
	res := &accessLiveResult{URL: base}
	status, body, err := do(http.MethodGet, "/api/ping", "")
	if err != nil {
		return res, nil
	}
	res.Running = status == http.StatusOK && strings.Contains(body, `"pong"`)
	status, _, err = do(http.MethodPost, "/api/connect/exchange", "{}")
	res.MCPMounted = res.Running && err == nil && status != http.StatusNotFound && status != http.StatusMethodNotAllowed
	return res, nil
}

func newMCPStatusCommand() *cobra.Command {
	var flags workspaceFlags
	var account, expect, url string
	cmd := &cobra.Command{
		Use: "status", Short: "show what an AI client can do with this workspace, and what stops it", Args: cobra.NoArgs,
		Long: "Read the configuration the live robot would load (no running server is needed) and print whether MCP and\n" +
			"approvals are on, the paired keys, what each AI principal may ask for, and every problem found.\n" +
			"With --expect the command exits 2 when that intent cannot work.",
	}
	flags.bind(cmd)
	cmd.Flags().StringVar(&account, "account", "", "only this account")
	cmd.Flags().StringVar(&expect, "expect", "", "exit 2 unless an AI client can do this: read, operate or trade")
	cmd.Flags().StringVar(&url, "url", "", "also check the running robot at this dashboard address")
	run := func(cmd *cobra.Command) (*accessReport, error) {
		if expect != "" && expect != "read" && expect != "operate" && expect != "trade" {
			return nil, fmt.Errorf("--expect must be read, operate or trade")
		}
		load, err := flags.load()
		if err != nil {
			return nil, err
		}
		src, err := loadAccess(load)
		if err != nil {
			return nil, err
		}
		report, err := buildAccessReport(src, account, time.Now())
		if err != nil {
			return nil, err
		}
		if url != "" {
			if report.Live, err = checkLive(cmd.Context(), url); err != nil {
				return nil, err
			}
			if !report.Live.Running {
				report.Problems = append(report.Problems, accessProblem{Severity: "error", Message: "no robot answers at " + report.Live.URL + ": start it with `bot trade`"})
			} else if !report.Live.MCPMounted {
				report.Problems = append(report.Problems, accessProblem{Severity: "error", Message: "the robot at " + report.Live.URL + " has no MCP endpoint: restart it after enabling api_server.mcp"})
			}
		}
		if expect != "" {
			ok := report.expectation(expect) && (report.Live == nil || report.Live.MCPMounted)
			report.Expect, report.ExpectOK = expect, &ok
		}
		return report, nil
	}
	exit := func(report *accessReport) error {
		if report.ExpectOK != nil && !*report.ExpectOK {
			return cmdkit.QueryExit{Code: 2}
		}
		return nil
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		report, err := run(cmd)
		if err != nil {
			return err
		}
		if err := printAccess(cmd.OutOrStdout(), report); err != nil {
			return err
		}
		return exit(report)
	}
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		report, err := run(cmd)
		if err != nil {
			return nil, cmdkit.Fail("invalid_configuration", err.Error())
		}
		return report, exit(report)
	})
	return cmd
}
