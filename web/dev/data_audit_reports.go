package dev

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

	"github.com/banbox/banbot/audit"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banexg"
	"github.com/gofiber/fiber/v2"
)

const (
	dataAuditReportDir    = "audit-reports"
	dataAuditMaxEntries   = 512
	dataAuditMaxFileBytes = 4 << 20
	dataAuditMaxListBytes = 32 << 20
)

var (
	dataAuditIDPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$`)
	dataAuditArchivePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	dataAuditReadSlots      = make(chan struct{}, 2)
	errDataAuditInvalid     = errors.New("invalid or oversized data audit report")
	errDataAuditLimit       = errors.New("data audit report scan limit exceeded")
)

type dataAuditReportSummary struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Archive    string `json:"archive,omitempty"`
	StartMS    *int64 `json:"start_ms,omitempty"`
	EndMS      *int64 `json:"end_ms,omitempty"`
	ModifiedMS int64  `json:"modified_ms"`
}

type dataAuditReportDetail struct {
	dataAuditReportSummary
	Report any `json:"report"`
}

type dataAuditRefreshEvidence struct {
	SHA256          string               `json:"stage_sha256"`
	Review          *audit.RefreshReport `json:"review"`
	BaselineAlerts  []audit.FlatAlert    `json:"baseline_alerts"`
	CandidateAlerts []audit.FlatAlert    `json:"candidate_alerts"`
	Applied         *bool                `json:"applied"`
}

type dataAuditFundingEvidence struct {
	StartMS    *int64                  `json:"start_ms"`
	StopMS     *int64                  `json:"stop_ms"`
	Matched    *int                    `json:"matched"`
	Missing    []banexg.FundingCash    `json:"missing_from_ledger"`
	Conflicts  []audit.FundingConflict `json:"conflicts"`
	LedgerOnly []string                `json:"ledger_only_ids"`
}

type dataAuditFilter struct {
	archive    string
	start, end *int64
}

func dataAuditHTTPError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return fiber.NewError(fiber.StatusNotFound, "data audit report not found")
	case errors.Is(err, errDataAuditInvalid):
		return fiber.NewError(fiber.StatusUnprocessableEntity, errDataAuditInvalid.Error())
	case errors.Is(err, errDataAuditLimit):
		return fiber.NewError(fiber.StatusServiceUnavailable, errDataAuditLimit.Error())
	default:
		return fiber.NewError(fiber.StatusInternalServerError, "failed to read data audit reports")
	}
}

func validDataAuditID(id string) bool {
	return dataAuditIDPattern.MatchString(id) && filepath.IsLocal(id+".json")
}

func openDataAuditRoot(dataDir string) (*os.Root, error) {
	if dataDir == "" {
		return nil, fs.ErrNotExist
	}
	base, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer base.Close()
	info, err := base.Lstat(dataAuditReportDir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fs.ErrNotExist
	}
	root, err := base.OpenRoot(dataAuditReportDir)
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

func listDataAuditReports(dataDir string, filter dataAuditFilter) ([]dataAuditReportSummary, error) {
	reports := make([]dataAuditReportSummary, 0)
	root, err := openDataAuditRoot(dataDir)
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
	entries, err := dir.ReadDir(dataAuditMaxEntries + 1)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if len(entries) > dataAuditMaxEntries {
		return nil, errDataAuditLimit
	}
	budget := int64(dataAuditMaxListBytes)
	for _, entry := range entries {
		id, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || !entry.Type().IsRegular() || !validDataAuditID(id) {
			continue
		}
		report, err := readDataAuditReport(root, id, &budget)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errDataAuditInvalid) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if filter.matches(report.dataAuditReportSummary) {
			reports = append(reports, report.dataAuditReportSummary)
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

func (f dataAuditFilter) matches(report dataAuditReportSummary) bool {
	return (f.archive == "" || f.archive == report.Archive) &&
		(f.start == nil || report.EndMS != nil && *report.EndMS > *f.start) &&
		(f.end == nil || report.StartMS != nil && *report.StartMS < *f.end)
}

func readDataAuditReport(root *os.Root, id string, budget *int64) (dataAuditReportDetail, error) {
	var report dataAuditReportDetail
	if !validDataAuditID(id) {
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
	if size == 0 || size > dataAuditMaxFileBytes {
		return report, errDataAuditInvalid
	}
	if size > *budget {
		return report, errDataAuditLimit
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
		return report, errDataAuditInvalid
	}
	report.ID = id
	report.ModifiedMS = opened.ModTime().UnixMilli()
	if !report.decode(raw) {
		return report, errDataAuditInvalid
	}
	return report, nil
}

func (r *dataAuditReportDetail) decode(raw []byte) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if _, refresh := fields["review"]; refresh {
		var artifact struct {
			Stage string `json:"stage"`
			dataAuditRefreshEvidence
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
		if dataAuditArchivePattern.MatchString(archive) {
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
		r.Report = artifact.dataAuditRefreshEvidence
		return true
	}
	var artifact struct {
		Account *execution.AccountKey `json:"account"`
		dataAuditFundingEvidence
	}
	if decoder.Decode(&artifact) != nil || artifact.Account == nil || artifact.Account.Validate() != nil ||
		artifact.StartMS == nil || artifact.StopMS == nil || *artifact.StartMS < 0 || *artifact.StopMS <= *artifact.StartMS ||
		artifact.Matched == nil || *artifact.Matched < 0 {
		return false
	}
	r.Kind = "funding"
	r.StartMS, r.EndMS = artifact.StartMS, artifact.StopMS
	r.Report = artifact.dataAuditFundingEvidence
	return true
}

func (r *dataAuditReportSummary) addEvidenceTime(at int64) {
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
