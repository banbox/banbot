// Package data holds the stored-data services behind the Web data pages: audit reports, series
// diagnostics, derived-series previews and the series-download rules. Nothing here depends on the Web
// server; callers hand in a Deps struct.
package data

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"

	"github.com/banbox/banbot/web/workspace/fail"

	"github.com/banbox/banbot/biz/audit"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
)

const (
	AuditReportDir    = "audit-reports"
	AuditMaxEntries   = 512
	AuditMaxFileBytes = 4 << 20
	auditMaxListBytes = 32 << 20
)

var (
	auditIDPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$`)
	auditArchivePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	ErrAuditInvalid     = errors.New("invalid or oversized data audit report")
	ErrAuditLimit       = errors.New("data audit report scan limit exceeded")
)

type AuditSummary struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Archive    string `json:"archive,omitempty"`
	StartMS    *int64 `json:"start_ms,omitempty"`
	EndMS      *int64 `json:"end_ms,omitempty"`
	ModifiedMS int64  `json:"modified_ms"`
}

type AuditDetail struct {
	AuditSummary
	Report any `json:"report"`
}

type auditRefreshEvidence struct {
	SHA256          string               `json:"stage_sha256"`
	Review          *audit.RefreshReport `json:"review"`
	BaselineAlerts  []audit.FlatAlert    `json:"baseline_alerts"`
	CandidateAlerts []audit.FlatAlert    `json:"candidate_alerts"`
	Applied         *bool                `json:"applied"`
}

type auditFundingEvidence struct {
	StartMS    *int64                  `json:"start_ms"`
	StopMS     *int64                  `json:"stop_ms"`
	Matched    *int                    `json:"matched"`
	Missing    []banexg.FundingCash    `json:"missing_from_ledger"`
	Conflicts  []audit.FundingConflict `json:"conflicts"`
	LedgerOnly []string                `json:"ledger_only_ids"`
}

// AuditFilter narrows the stored reports: Start and End bound the data range a report covers.
type AuditFilter struct {
	Archive    string
	Start, End *int64
}

// ValidArchiveName reports whether name is a refresh archive file name an audit filter may use.
func ValidArchiveName(name string) bool { return auditArchivePattern.MatchString(name) }

// ErrAuditBusy means the concurrent audit read slots are taken.
var ErrAuditBusy = errors.New("data audit report reader is busy")

// AuditReader reads the audit reports under a data directory; at most two reads run at once.
type AuditReader struct {
	dataDir func() string
	slots   chan struct{}
}

// NewAuditReader reads the reports below the directory dataDir returns.
func NewAuditReader(dataDir func() string) *AuditReader {
	return &AuditReader{dataDir: dataDir, slots: make(chan struct{}, 2)}
}

func (r *AuditReader) acquire() (release func(), err error) {
	select {
	case r.slots <- struct{}{}:
		return func() { <-r.slots }, nil
	default:
		return nil, ErrAuditBusy
	}
}

// List returns the reports matching filter, newest first.
func (r *AuditReader) List(filter AuditFilter) ([]AuditSummary, error) {
	release, err := r.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	return listAuditReports(r.dataDir(), filter)
}

// Read returns one report by ID.
func (r *AuditReader) Read(id string) (AuditDetail, error) {
	release, err := r.acquire()
	if err != nil {
		return AuditDetail{}, err
	}
	defer release()
	root, err := openAuditRoot(r.dataDir())
	if err != nil {
		return AuditDetail{}, err
	}
	defer root.Close()
	budget := int64(AuditMaxFileBytes)
	return readAuditReport(root, id, &budget)
}

// ValidAuditID reports whether id is a well-formed report ID.
func ValidAuditID(id string) bool {
	return auditIDPattern.MatchString(id) && filepath.IsLocal(id+".json")
}

func openAuditRoot(dataDir string) (*os.Root, error) {
	if dataDir == "" {
		return nil, fs.ErrNotExist
	}
	base, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer base.Close()
	info, err := base.Lstat(AuditReportDir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fs.ErrNotExist
	}
	root, err := base.OpenRoot(AuditReportDir)
	if err != nil {
		return nil, err
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(info, opened) {
		root.Close()
		return nil, fs.ErrNotExist
	}
	return root, nil
}

func listAuditReports(dataDir string, filter AuditFilter) ([]AuditSummary, error) {
	reports := make([]AuditSummary, 0)
	root, err := openAuditRoot(dataDir)
	if errors.Is(err, fs.ErrNotExist) {
		return reports, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	entries, err := dir.ReadDir(AuditMaxEntries + 1)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if len(entries) > AuditMaxEntries {
		return nil, ErrAuditLimit
	}
	budget := int64(auditMaxListBytes)
	for _, entry := range entries {
		id, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || !entry.Type().IsRegular() || !ValidAuditID(id) {
			continue
		}
		report, err := readAuditReport(root, id, &budget)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, ErrAuditInvalid) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if filter.matches(report.AuditSummary) {
			reports = append(reports, report.AuditSummary)
		}
	}
	sort.Slice(reports, func(i, j int) bool {
		if reports[i].ModifiedMS == reports[j].ModifiedMS {
			return reports[i].ID < reports[j].ID
		}
		return reports[i].ModifiedMS > reports[j].ModifiedMS
	})
	return reports, nil
}

func (f AuditFilter) matches(report AuditSummary) bool {
	return (f.Archive == "" || f.Archive == report.Archive) &&
		(f.Start == nil || report.EndMS != nil && *report.EndMS > *f.Start) &&
		(f.End == nil || report.StartMS != nil && *report.StartMS < *f.End)
}

func readAuditReport(root *os.Root, id string, budget *int64) (AuditDetail, error) {
	var report AuditDetail
	if !ValidAuditID(id) {
		return report, fs.ErrNotExist
	}
	name := id + ".json"
	info, err := root.Lstat(name)
	if err != nil {
		return report, err
	}
	if !info.Mode().IsRegular() {
		return report, fs.ErrNotExist
	}
	// A FIFO replacing the checked entry must not block the open.
	file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return report, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return report, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return report, fs.ErrNotExist
	}
	size := opened.Size()
	if size == 0 || size > AuditMaxFileBytes {
		return report, ErrAuditInvalid
	}
	if size > *budget {
		return report, ErrAuditLimit
	}
	raw, err := io.ReadAll(io.LimitReader(file, size))
	*budget -= int64(len(raw))
	if err != nil {
		return report, err
	}
	current, err := file.Stat()
	if err != nil {
		return report, err
	}
	if int64(len(raw)) != size || current.Size() != size || !current.ModTime().Equal(opened.ModTime()) {
		return report, ErrAuditInvalid
	}
	report.ID = id
	report.ModifiedMS = opened.ModTime().UnixMilli()
	if !report.decode(raw) {
		return report, ErrAuditInvalid
	}
	return report, nil
}

func (r *AuditDetail) decode(raw []byte) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if _, refresh := fields["review"]; refresh {
		var artifact struct {
			Stage string `json:"stage"`
			auditRefreshEvidence
		}
		if decoder.Decode(&artifact) != nil || artifact.Stage == "" || artifact.Review == nil ||
			artifact.Applied == nil || *artifact.Applied || len(artifact.SHA256) != 64 {
			return false
		}
		if _, err := hex.DecodeString(artifact.SHA256); err != nil {
			return false
		}
		r.Kind = "refresh-review"
		archive := path.Base(strings.ReplaceAll(artifact.Stage, `\`, "/"))
		if auditArchivePattern.MatchString(archive) {
			r.Archive = archive
		}
		for _, change := range artifact.Review.Changes {
			r.addEvidenceTime(change.TimeMS)
		}
		for _, alerts := range [][]audit.FlatAlert{artifact.BaselineAlerts, artifact.CandidateAlerts} {
			for _, alert := range alerts {
				r.addEvidenceTime(alert.TimeMS)
			}
		}
		r.Report = artifact.auditRefreshEvidence
		return true
	}
	var artifact struct {
		Account *ledger.AccountKey `json:"account"`
		auditFundingEvidence
	}
	if decoder.Decode(&artifact) != nil || artifact.Account == nil || artifact.Account.Validate() != nil ||
		artifact.StartMS == nil || artifact.StopMS == nil || *artifact.StartMS < 0 || *artifact.StopMS <= *artifact.StartMS ||
		artifact.Matched == nil || *artifact.Matched < 0 {
		return false
	}
	r.Kind = "funding"
	r.StartMS, r.EndMS = artifact.StartMS, artifact.StopMS
	r.Report = artifact.auditFundingEvidence
	return true
}

func (r *AuditSummary) addEvidenceTime(at int64) {
	if at < 0 || at == math.MaxInt64 {
		return
	}
	if r.StartMS == nil || at < *r.StartMS {
		r.StartMS = &at
	}
	end := at + 1
	if r.EndMS == nil || end > *r.EndMS {
		r.EndMS = &end
	}
}

// ListFrom is List without the first offset reports.
func (r *AuditReader) ListFrom(filter AuditFilter, offset int64) ([]AuditSummary, error) {
	reports, err := r.List(filter)
	if err != nil {
		return nil, AuditFailure(err)
	}
	if int64(len(reports)) <= offset {
		return nil, nil
	}
	return reports[offset:], nil
}

// ReadReport is Read with the failure mapped to the status the page expects.
func (r *AuditReader) ReadReport(id string) (AuditDetail, error) {
	report, err := r.Read(id)
	return report, AuditFailure(err)
}

// AuditFailure maps an audit report read failure to the status the page expects.
func AuditFailure(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, fs.ErrNotExist):
		return fail.New(404, "data audit report not found")
	case errors.Is(err, ErrAuditInvalid):
		return fail.New(422, ErrAuditInvalid.Error())
	case errors.Is(err, ErrAuditLimit), errors.Is(err, ErrAuditBusy):
		return fail.New(503, err.Error())
	}
	return fail.New(500, "failed to read data audit reports")
}
