package tool

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
)

// MarketsPayload is the payload of `tool markets`.
type MarketsPayload struct {
	SchemaVersion int                       `json:"schema_version"`
	Backend       string                    `json:"backend"`
	Markets       []readmodel.MarketSummary `json:"markets"`
	Scopes        []readmodel.ScopeSummary  `json:"scopes"`
	Tables        []readmodel.Table         `json:"tables,omitempty"`
}

// NewMarkets is `tool markets`: the configured markets with their instrument counts, the scopes present in the
// database and, with --tables, the stable table and column contract of the read model.
func NewMarkets() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var tables bool
	cmd := &cobra.Command{Use: "markets", Short: "list configured markets, database scopes and the read-model table contract", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().BoolVar(&tables, "tables", false, "include the stable table and column contract")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, cfg *config.Config) (any, error) {
			markets, err := r.SummarizeMarkets(ctx, cfg.Markets)
			if err != nil {
				return nil, err
			}
			scopes, err := r.ListScopes(ctx)
			if err != nil {
				return nil, err
			}
			out := MarketsPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Markets: markets, Scopes: scopes}
			if tables {
				out.Tables = readmodel.Tables()
			}
			return out, nil
		})
	})
	return cmd
}

// CalendarList is the payload of `tool calendar` without --id/--sid.
type CalendarList struct {
	SchemaVersion int                      `json:"schema_version"`
	Backend       string                   `json:"backend"`
	Calendars     []readmodel.CalendarInfo `json:"calendars"`
}

// CalendarDetail is the payload of `tool calendar --id` or `--sid`.
type CalendarDetail struct {
	SchemaVersion int                     `json:"schema_version"`
	Backend       string                  `json:"backend"`
	Calendar      *readmodel.CalendarInfo `json:"calendar"`
	Days          []readmodel.CalendarDay `json:"days"`
	// Truncated is true when more days than --limit lie in the requested range.
	Truncated bool `json:"truncated"`
}

// NewCalendar is `tool calendar`: the stored calendars, or the sessions of one calendar (by id or by the sid of
// an instrument that follows it).
func NewCalendar() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var id string
	var sid int32
	var from, to int32
	var limit int
	cmd := &cobra.Command{Use: "calendar", Short: "list stored trading calendars or show the sessions of one", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&id, "id", "", "calendar id")
	cmd.Flags().Int32Var(&sid, "sid", 0, "use the calendar of this instrument")
	cmd.Flags().Int32Var(&from, "from", 0, "first trading day, YYYYMMDD (default: start of the calendar)")
	cmd.Flags().Int32Var(&to, "to", 0, "last trading day, YYYYMMDD (default: end of the calendar)")
	cmd.Flags().IntVar(&limit, "limit", 400, "maximum trading days returned (1 to 5000)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if sid < 0 || from < 0 || to < 0 || limit < 1 || limit > 5000 || id != "" && sid > 0 {
			return nil, cmdkit.Fail("invalid_arguments", "Use either --id or --sid, non-negative dates and a limit from 1 to 5000.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			if sid > 0 {
				detail, err := r.GetInstrument(ctx, sid)
				if err != nil {
					return nil, err
				}
				if detail == nil || detail.CalendarID == "" {
					return nil, cmdkit.Fail("not_found", "The instrument is unknown or follows no stored calendar.")
				}
				id = detail.CalendarID
			}
			if id == "" {
				list, err := r.ListCalendars(ctx)
				if err != nil {
					return nil, err
				}
				return CalendarList{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Calendars: list}, nil
			}
			info, err := r.GetCalendar(ctx, id)
			if err != nil {
				return nil, err
			}
			if info == nil {
				return nil, cmdkit.Fail("not_found", "No calendar with this id is stored.")
			}
			if from == 0 {
				from = info.FromDay
			}
			if to == 0 {
				to = info.ToDay
			}
			days, err := r.CalendarDays(ctx, id, from, to)
			if err != nil {
				return nil, err
			}
			out := CalendarDetail{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Calendar: info, Days: days}
			if len(days) > limit {
				out.Days, out.Truncated = days[:limit], true
			}
			return out, nil
		})
	})
	return cmd
}

// CoverageList is the payload of `tool ranges`.
type CoverageList struct {
	SchemaVersion int                  `json:"schema_version"`
	Backend       string               `json:"backend"`
	Items         []readmodel.Coverage `json:"items"`
	Total         int                  `json:"total"`
	Next          string               `json:"next"`
}

// SegmentList is the payload of `tool ranges --segments`.
type SegmentList struct {
	SchemaVersion int                 `json:"schema_version"`
	Backend       string              `json:"backend"`
	Segments      []readmodel.Segment `json:"segments"`
}

// NewRanges is `tool ranges`: the stored coverage of series, or every stored span of one instrument.
func NewRanges() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var query readmodel.RangeQuery
	var hasData string
	var segments bool
	cmd := &cobra.Command{Use: "ranges", Short: "show the stored data coverage of instruments", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().Int32Var(&query.Sid, "sid", 0, "instrument sid")
	cmd.Flags().StringVar(&query.Table, "table", "", "physical table, for example bar_stock_1d")
	cmd.Flags().StringVar(&query.Source, "source", "", "series source; kline selects every bar table")
	cmd.Flags().StringVar(&query.Timeframe, "timeframe", "", "stored timeframe")
	cmd.Flags().StringVar(&hasData, "has-data", "", "true: spans with data, false: checked-empty spans")
	cmd.Flags().BoolVar(&segments, "segments", false, "list the individual spans of --sid instead of the summary")
	cmd.Flags().StringVar(&query.Cursor, "cursor", "", "next of the previous page")
	cmd.Flags().IntVar(&query.Limit, "limit", readmodel.DefaultLimit, "maximum rows (1 to 500)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		switch hasData {
		case "":
		case "true", "false":
			v := hasData == "true"
			query.HasData = &v
		default:
			return nil, cmdkit.Fail("invalid_arguments", "--has-data must be true or false.")
		}
		if query.Sid < 0 || query.Limit < 1 || query.Limit > readmodel.MaxLimit || segments && query.Sid == 0 {
			return nil, cmdkit.Fail("invalid_arguments", "Specify a non-negative sid (required with --segments) and a limit from 1 to 500.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			if segments {
				list, err := r.ListSegments(ctx, query.Sid, query.Table, query.Timeframe)
				if err != nil {
					return nil, err
				}
				return SegmentList{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Segments: list}, nil
			}
			page, err := r.ListCoverage(ctx, query)
			if err != nil {
				return nil, readError(err)
			}
			return CoverageList{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Items: page.Items, Total: page.Total, Next: page.Next}, nil
		})
	})
	return cmd
}

// NewSid is `tool sid`: export and verify the (scope, symbol) -> sid identity mapping.
func NewSid() *cobra.Command {
	cmd := &cobra.Command{Use: "sid", Short: "export and verify the (scope, symbol) to sid mapping"}
	cmd.AddCommand(newSidExport(), newSidVerify())
	return cmd
}

func newSidExport() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var scope, from, out string
	cmd := &cobra.Command{Use: "export", Short: "export the (scope, symbol) to sid mapping of the database or of the SID registry", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&scope, "scope", "", "export one scope only")
	cmd.Flags().StringVar(&from, "from", readmodel.SIDSourceInstrument, "instrument (live instruments) or registry (database.sid_registry_url)")
	cmd.Flags().StringVar(&out, "out", "", "write the mapping to this file instead of the command output")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if from != readmodel.SIDSourceInstrument && from != readmodel.SIDSourceRegistry {
			return nil, cmdkit.Fail("invalid_arguments", "--from must be instrument or registry.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, cfg *config.Config) (any, error) {
			var mapping *readmodel.SIDMapping
			var err error
			if from == readmodel.SIDSourceRegistry {
				url := ""
				if cfg.Database != nil {
					url = strings.TrimSpace(cfg.Database.SIDRegistryURL)
				}
				if url == "" {
					return nil, cmdkit.Fail("invalid_config", "database.sid_registry_url is not configured.")
				}
				if mapping, err = readmodel.ExportRegistrySIDs(ctx, url); err != nil {
					return nil, cmdkit.Fail("database_read_failed", err.Error())
				}
				if scope != "" {
					mapping.Items = filterScope(mapping.Items, scope)
					mapping.Count = len(mapping.Items)
				}
			} else if mapping, err = r.ExportSIDs(ctx, scope); err != nil {
				return nil, err
			}
			if out == "" {
				return mapping, nil
			}
			if err := writeJSONFile(out, mapping); err != nil {
				return nil, cmdkit.Fail("output_failed", "Could not write the mapping file.")
			}
			return map[string]any{"schema_version": readmodel.SchemaVersion, "source": mapping.Source, "count": mapping.Count, "out": out}, nil
		})
	})
	return cmd
}

func filterScope(items []readmodel.SIDEntry, scope string) []readmodel.SIDEntry {
	out := items[:0]
	for _, item := range items {
		if item.Scope == scope {
			out = append(out, item)
		}
	}
	return out
}

func writeJSONFile(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}

func newSidVerify() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var mappingPath string
	cmd := &cobra.Command{Use: "verify", Short: "verify an exported mapping against this database (exit 1 when it differs)", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&mappingPath, "mapping", "", "mapping file written by `tool sid export` (a bare envelope or its data); - reads stdin")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if mappingPath == "" {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --mapping.")
		}
		want, err := readMapping(cmd.InOrStdin(), mappingPath)
		if err != nil {
			return nil, err
		}
		result, err := cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			return r.VerifySIDs(ctx, want)
		})
		if err != nil {
			return nil, err
		}
		if v, ok := result.(*readmodel.SIDVerification); ok && !v.OK {
			if on, _ := cmd.Flags().GetBool("json"); !on && cmd.Annotations["banbot/json-query"] != "true" {
				// the JSON envelope carries the result itself; the plain mode prints it before the failing exit
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				_ = enc.Encode(result)
			}
			return result, cmdkit.QueryExit{Code: 1}
		}
		return result, nil
	})
	return cmd
}

// readMapping reads a mapping file: the data of `tool sid export --json` or the whole envelope.
func readMapping(stdin io.Reader, path string) ([]readmodel.SIDEntry, error) {
	var raw []byte
	var err error
	if path == "-" {
		raw, err = io.ReadAll(io.LimitReader(stdin, 256<<20))
	} else {
		raw, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, cmdkit.Fail("invalid_arguments", "Could not read the mapping file.")
	}
	var doc struct {
		Items []readmodel.SIDEntry `json:"items"`
		Data  *struct {
			Items []readmodel.SIDEntry `json:"items"`
		} `json:"data"`
		SchemaVersion int `json:"schema_version"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, cmdkit.Fail("invalid_arguments", "The mapping file is not valid JSON.")
	}
	items := doc.Items
	if doc.Data != nil {
		items = doc.Data.Items
	}
	if len(items) == 0 {
		return nil, cmdkit.Fail("invalid_arguments", "The mapping file lists no items.")
	}
	for _, item := range items {
		if item.Scope == "" || item.Symbol == "" || item.Sid <= 0 {
			return nil, cmdkit.Fail("invalid_arguments", fmt.Sprintf("The mapping entry %q has no scope, symbol or sid.", item.Symbol))
		}
	}
	return items, nil
}
