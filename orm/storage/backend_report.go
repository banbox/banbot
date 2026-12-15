package storage

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Backend sources: how a database config selected its backend.
const (
	BackendSourceExplicit = "db_type"       // database.db_type names the backend
	BackendSourcePort     = "port"          // db_type is unset; the default port of a backend decided
	BackendSourceAssumed  = "assumed_probe" // db_type is unset on another port: QuestDB is assumed until a connection probes it
)

// Issue codes of InspectBackend.
const (
	IssueDbTypeUnset           = "db_type_unset"
	IssueStorageBackendMissing = "storage_backend_missing"
	IssueStorageBackendAssumed = "db_type_ambiguous"
	IssueStorageURLInvalid     = "database_url_invalid"
)

// BackendReport is the static answer of "which backend does this database config resolve to". It is computed
// without a database login, a download or any write.
type BackendReport struct {
	Backend string `json:"backend"` // "questdb", "timescale" or "unknown"
	Source  string `json:"source"`  // BackendSource*
	Local   bool   `json:"local"`   // the database host is this machine
	// QuestDBInstalled and QuestDBListening describe a local QuestDB (only set for a local QuestDB backend): the
	// launcher was found on this machine, and something accepts connections on the PGWire port right now.
	QuestDBInstalled bool `json:"questdb_installed,omitempty"`
	QuestDBListening bool `json:"questdb_listening,omitempty"`
	// NeedsInstall is true when the backend is a local QuestDB that is neither running nor installed: a start
	// then fails with storage_backend_missing until `bot tool install-questdb` (or a manual install) ran.
	NeedsInstall bool `json:"needs_install"`
	// Problems are warnings: code and message (no URL, no credentials).
	Problems []BackendProblem `json:"-"` // reported as warnings by the caller
}

// BackendProblem is one finding of InspectBackend.
type BackendProblem struct {
	Code    string
	Field   string
	Message string
}

// InspectBackend resolves the backend of a database config and checks, without side effects, what a start
// would need. The only I/O is a stat of the QuestDB launcher paths and one short loopback TCP dial.
func InspectBackend(dbCfg *config.DatabaseConfig, dataDir string) *BackendReport {
	if dbCfg == nil || strings.TrimSpace(dbCfg.Url) == "" {
		return nil
	}
	rep := &BackendReport{Backend: "unknown"}
	poolCfg, err := pgxpool.ParseConfig(NormalizeDatabaseURL(dbCfg.Url))
	if err != nil {
		rep.Problems = append(rep.Problems, BackendProblem{IssueStorageURLInvalid, "database.url", "database.url is not a valid connection URL"})
		return rep
	}
	questDB, known, err := databaseBackendForPoolConfig(dbCfg, poolCfg)
	if err != nil {
		rep.Problems = append(rep.Problems, BackendProblem{"db_type_invalid", "database.db_type", "database.db_type must be questdb or timescale"})
		return rep
	}
	port := poolCfg.ConnConfig.Port
	rep.Local = isLoopbackHost(poolCfg.ConnConfig.Host)
	if questDB {
		rep.Backend = "questdb"
	} else {
		rep.Backend = "timescale"
	}
	switch {
	case strings.TrimSpace(dbCfg.DbType) != "":
		rep.Source = BackendSourceExplicit
	case known:
		rep.Source = BackendSourcePort
		rep.Problems = append(rep.Problems, BackendProblem{IssueDbTypeUnset, "database.db_type",
			fmt.Sprintf("database.db_type is not set: the backend is taken from port %d (%s); set db_type explicitly", port, rep.Backend)})
	default:
		rep.Source = BackendSourceAssumed
		rep.Problems = append(rep.Problems, BackendProblem{IssueStorageBackendAssumed, "database.db_type",
			fmt.Sprintf("database.db_type is not set and port %d is not a default port: QuestDB is assumed until a connection probes it; set db_type explicitly", port)})
	}
	if rep.Backend == "questdb" && rep.Local {
		bin, _ := qdbPaths(dataDir)
		rep.QuestDBInstalled = bin != ""
		rep.QuestDBListening = listening(port)
		if !rep.QuestDBInstalled && !rep.QuestDBListening {
			rep.NeedsInstall = true
			rep.Problems = append(rep.Problems, BackendProblem{IssueStorageBackendMissing, "database.url",
				fmt.Sprintf("a local QuestDB is expected on 127.0.0.1:%d but it is neither running nor installed on this machine; a start fails with storage_backend_missing. "+
					"Run `bot tool install-questdb` (needs network) or install QuestDB yourself, or point database.url at a running server, or use db_type: timescale", port)})
		}
	}
	return rep
}

func listening(port uint16) bool {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))), 300*time.Millisecond)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// isLoopbackHost reports a database host that is this machine: localhost, a loopback address or a unix socket path.
func isLoopbackHost(host string) bool {
	host = strings.Trim(strings.TrimSpace(host), "[]")
	if host == "" || strings.HasPrefix(host, "/") || strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// QdbInstalled reports whether a QuestDB launcher is installed on this machine (a stat of the standard locations).
func QdbInstalled(dataDir string) (bool, string) {
	bin, _ := qdbPaths(dataDir)
	return bin != "", bin
}
