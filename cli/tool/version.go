package tool

import (
	"fmt"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/spf13/cobra"
)

// VersionSchemaVersion is the schema_version of the `version --json` result.
const VersionSchemaVersion = 1

// VersionInfo is the `data` of `version --json`: compiled-in constants only, no database or file is read.
type VersionInfo struct {
	SchemaVersion  int               `json:"schema_version"`
	Version        string            `json:"version"`
	UIVersion      string            `json:"ui_version"`
	BtFeatureLevel int               `json:"bt_feature_level"`
	WireVersion    int               `json:"wire_version"`
	ExecSchema     int               `json:"exec_schema"`
	Migrations     MigrationVersions `json:"migrations"`
	GoVersion      string            `json:"go_version"`
	OS             string            `json:"os"`
	Arch           string            `json:"arch"`
	Build          BuildInfo         `json:"build"`
}

// MigrationVersions lists the versions of the embedded schema migration scripts, ascending.
type MigrationVersions struct {
	Postgres MigrationScript `json:"postgres"`
	QuestDB  MigrationScript `json:"questdb"`
}

// MigrationScript is one backend's migration script: its newest version and every version it defines.
type MigrationScript struct {
	Latest   int   `json:"latest"`
	Versions []int `json:"versions"`
}

// BuildInfo is the VCS stamp the Go toolchain embedded; empty fields are unknown (for example `go run`).
type BuildInfo struct {
	Module      string `json:"module"`
	VCSRevision string `json:"vcs_revision"`
	VCSTime     string `json:"vcs_time"`
	VCSModified bool   `json:"vcs_modified"`
}

var migrationMarker = regexp.MustCompile(`(?m)^-- version (\d+)\s*$`)

// scriptVersions lists the `-- version N` markers of a migration script in order.
func scriptVersions(ddl string) MigrationScript {
	res := MigrationScript{Versions: []int{}}
	for _, m := range migrationMarker.FindAllStringSubmatch(ddl, -1) {
		n, _ := strconv.Atoi(m[1])
		res.Versions = append(res.Versions, n)
		res.Latest = max(res.Latest, n)
	}
	return res
}

// Version collects the version information of this build.
func Version() *VersionInfo {
	info := &VersionInfo{
		SchemaVersion: VersionSchemaVersion, Version: core.Version, UIVersion: core.UIVersion,
		BtFeatureLevel: core.BtFeatureLevel, WireVersion: int(banio.WireVersion), ExecSchema: entry.ExecSchemaVersion,
		Migrations: MigrationVersions{Postgres: scriptVersions(storage.DdlPgMigrations), QuestDB: scriptVersions(storage.DdlQdbMigrations)},
		GoVersion:  runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH,
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		info.Build.Module = bi.Main.Path
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				info.Build.VCSRevision = s.Value
			case "vcs.time":
				info.Build.VCSTime = s.Value
			case "vcs.modified":
				info.Build.VCSModified = s.Value == "true"
			}
		}
	}
	return info
}

func NewVersion() *cobra.Command {
	cmd := &cobra.Command{
		Use: "version", Short: "show the application version and the compiled-in schema versions", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintln(cmd.OutOrStdout(), "banbot", core.Version)
			return err
		},
	}
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) { return Version(), nil })
	return cmd
}
