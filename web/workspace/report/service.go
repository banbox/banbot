package report

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	optools "github.com/banbox/banbot/opt/tools"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banbot/web/base"
	utils2 "github.com/banbox/banexg/utils"
)

// Deps is what the report readers need from the hosting server.
type Deps struct {
	// Layout locates the backtest and data directories.
	Layout func() Layout
	// Task loads one task row; a missing row is sql.ErrNoRows.
	Task func(ctx context.Context, id int64) (*ormu.Task, error)
	// FindTasks lists task rows.
	FindTasks func(ctx context.Context, params ormu.FindTasksParams) ([]*ormu.Task, error)
	// DataSource renders the data-source evidence of a configuration.
	DataSource func(cfg *config.Config, namespace any) map[string]any
	// SymbolViews renders the instruments of the markets a configuration names, as far as the
	// runtime has them; nil when it has no symbol registry.
	SymbolViews func(cfg *config.Config) map[string]*base.SymbolView
}

// Service reads the reports of finished backtests.
type Service struct {
	Deps
	orders OrderCache
}

// NewService builds a report reader.
func NewService(deps Deps) *Service { return &Service{Deps: deps} }

// errTaskNotFound reads "backtest task not found" and matches ErrNotFound.
var errTaskNotFound = fmt.Errorf("%w", notFound("backtest task not found"))

// BacktestTask loads a task and requires it to be a backtest.
func (s *Service) BacktestTask(ctx context.Context, id int64) (*ormu.Task, error) {
	task, err := s.Task(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || err == nil && task.Mode != "backtest" {
		return nil, errTaskNotFound
	}
	return task, err
}

// ReportDir resolves the report directory of a task that holds marker.
func (s *Service) ReportDir(ctx context.Context, taskID int64, marker string) (string, error) {
	task, err := s.Task(ctx, taskID)
	if err != nil {
		return "", fmt.Errorf("query task failed: %w", err)
	}
	dirs, err := s.Layout().ReportDirs(task)
	if err != nil {
		return "", err
	}
	return FirstDir(dirs, marker), nil
}

// TaskDir resolves the directory a task path points at.
func (s *Service) TaskDir(ctx context.Context, taskID int64) (string, error) {
	task, err := s.Task(ctx, taskID)
	if err != nil {
		return "", fmt.Errorf("query task failed: %w", err)
	}
	return s.Layout().BaseDir(task)
}

// ReadResult parses a detail.json report.
func ReadResult(path string) (*opt.BTResult, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read file failed: %w", err)
	}
	res := new(opt.BTResult)
	if err := utils2.Unmarshal(data, res, utils2.JsonNumAuto); err != nil {
		return nil, fmt.Errorf("unmarshal json failed: %w", err)
	}
	return res, nil
}

// ListQuery filters the task list; Limit rows come back, newest first, below MaxID. With Sort (an
// ormu.TaskSort* key) the rows come best first and Offset pages them instead of MaxID.
type ListQuery struct {
	Mode, Path, Strat, Period, Range string
	MinStart, MaxStart, MaxID        int64
	Limit                            int64
	Assets                           bool
	Sort                             string
	Offset                           int64
}

// List returns task rows merged with report metadata (and the card curves on request).
func (s *Service) List(ctx context.Context, q ListQuery) ([]map[string]any, error) {
	var startMS, endMS int64
	if q.Range != "" {
		startMS, endMS, _ = config.ParseTimeRange(q.Range)
	}
	tasks, err := s.FindTasks(ctx, ormu.FindTasksParams{Mode: q.Mode, Path: q.Path, Strat: q.Strat, Period: q.Period,
		StartAt: startMS, StopAt: endMS, MinStart: q.MinStart, MaxStart: q.MaxStart, MaxID: q.MaxID, Limit: q.Limit,
		Sort: q.Sort, Offset: q.Offset})
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]any, 0, len(tasks))
	for _, task := range tasks {
		row := task.ToMap()
		AppendMetadata(task, row)
		if q.Assets {
			s.appendCard(task, row)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// appendCard adds the card curves of a finished task to its row.
func (s *Service) appendCard(task *ormu.Task, row map[string]any) {
	if task == nil || task.Path == "" || task.Status < int64(ormu.BtStatusDone) {
		return
	}
	dirs, err := s.Layout().ReportDirs(task)
	if err != nil {
		return
	}
	reals, used := LoadCard(dirs)
	if len(reals) == 0 {
		return
	}
	row["reals"] = reals
	if len(used) > 0 {
		row["used"] = used
	}
}

// Detail reads the report of one task: the unified run.json when present, otherwise detail.json
// with the configuration's instruments. With research set the comparison inputs are attached.
func (s *Service) Detail(ctx context.Context, id int64, research bool) (map[string]any, error) {
	task, err := s.Task(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("query task failed: %w", err)
	}
	layout := s.Layout()
	basePath, err := layout.BaseDir(task)
	if err != nil {
		return nil, err
	}
	reportDirs, err := layout.ReportDirs(task)
	if err != nil {
		return nil, err
	}
	btPath := FirstDir(reportDirs, "detail.json")
	unified, unifiedPath, err := ReadUnified(basePath)
	if err != nil {
		return nil, err
	}
	taskMap := task.ToMap()
	AppendMetadata(task, taskMap)
	if unified != nil {
		result := map[string]any{"path": unifiedPath, "task": taskMap, "unified": unified}
		if research {
			result["research"] = s.RunInfo(task)
			result["result_source"] = "run.json"
		}
		return result, nil
	}

	configPath := filepath.Join(basePath, "config.yml")
	if !fsx.Exists(configPath) {
		configPath = filepath.Join(btPath, "config.yml")
	}
	var cfg *config.Config
	var configWarnings []string
	if fsx.Exists(configPath) {
		// the stored configuration of a finished run is read, not run: removed keys are warnings
		spec, warnings, err := config.LoadStored(&config.LoadOptions{Configs: []string{configPath}, NoDefault: true, DataDir: layout.DataDir})
		if err != nil {
			return nil, err
		}
		cfg, configWarnings = TaskConfig(spec), warnings
	}
	detailPath := filepath.Join(btPath, "detail.json")
	var detail *opt.BTResult
	source := ""
	if fsx.Exists(detailPath) {
		if detail, err = ReadResult(detailPath); err != nil {
			return nil, fmt.Errorf("parse backtest result failed: %w", err)
		}
		source = "detail.json"
	} else if cfg != nil && cfg.TimeRange != nil {
		detail = &opt.BTResult{StartMS: cfg.TimeRange.StartMS, EndMS: cfg.TimeRange.EndMS, OutDir: btPath}
	}
	var symbols map[string]*base.SymbolView
	if cfg != nil && len(cfg.Markets) > 0 && s.SymbolViews != nil {
		symbols = s.SymbolViews(cfg)
	}
	result := map[string]any{"path": btPath, "detail": detail, "task": taskMap, "exsMap": symbols}
	if noData := NoDataOf(task); noData != nil {
		result["no_data"], result["no_data_reason"] = true, noData
	}
	if len(configWarnings) > 0 {
		result["config_warnings"] = configWarnings
	}
	if card := LoadRunCard(btPath); card != nil {
		result["run_card"] = card
	}
	if advice := LoadAdviceReport(btPath); advice != nil {
		result["advice"] = advice
	}
	if research {
		result["research"] = s.RunInfo(task)
		result["result_source"] = source
	}
	return result, nil
}

// OrdersRequest selects a window of the orders of one backtest.
type OrdersRequest struct {
	TaskID int64
	Query  OrderQuery
	Offset int
	Limit  int
	// Indexed asks for the report directory index of each returned order.
	Indexed bool
}

func (s *Service) filteredOrders(ctx context.Context, id int64, q OrderQuery, indexed bool) ([]*ormo.InOutOrder, map[*ormo.InOutOrder]int, error) {
	task, err := s.Task(ctx, id)
	if err != nil {
		return nil, nil, fmt.Errorf("query task failed: %w", err)
	}
	dirs, err := s.Layout().ReportDirs(task)
	if err != nil {
		return nil, nil, err
	}
	all, index, err := loadOrders(&s.orders, dirs, indexed)
	if err != nil {
		return nil, nil, err
	}
	return q.Filter(all), index, nil
}

// Orders returns a sorted window of the orders of a backtest.
func (s *Service) Orders(ctx context.Context, req OrdersRequest) (OrderPage, error) {
	orders, index, err := s.filteredOrders(ctx, req.TaskID, req.Query, req.Indexed)
	if err != nil {
		return OrderPage{}, err
	}
	req.Query.Sort(orders)
	page := OrderPage{Total: len(orders)}
	page.Items, page.Next = Window(orders, req.Offset, req.Limit)
	if index != nil {
		page.Indices = make([]int, len(page.Items))
		for i, od := range page.Items {
			page.Indices[i] = index[od]
		}
	}
	return page, nil
}

// OrderSummary summarises the orders of a backtest that pass the filters.
func (s *Service) OrderSummary(ctx context.Context, id int64, q OrderQuery) (any, error) {
	orders, _, err := s.filteredOrders(ctx, id, q, false)
	if err != nil {
		return nil, err
	}
	return ormo.SummarizeTrades(orders), nil
}

// ConfigText reads the configuration snapshot file of a task.
func (s *Service) ConfigText(ctx context.Context, id int64) (string, error) {
	layout := s.Layout()
	btPath, err := s.TaskDir(ctx, id)
	if err != nil {
		return "", fmt.Errorf("get backtest path failed: %w", err)
	}
	configPath := filepath.Join(btPath, "config.yml")
	if !fsx.Exists(configPath) {
		if btPath, err = s.ReportDir(ctx, id, "config.yml"); err != nil {
			return "", fmt.Errorf("get backtest path failed: %w", err)
		}
		configPath = filepath.Join(btPath, "config.yml")
	}
	baseDir, err := filepath.Abs(layout.DataDir)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(baseDir, configPath)
	if err != nil {
		return "", err
	}
	content, err := ReadSnapshot(baseDir, rel)
	if err != nil {
		return "", fmt.Errorf("read config file failed: %w", err)
	}
	return string(content), nil
}

// FileNode is one entry of a report file tree.
type FileNode struct {
	Path  string `json:"path"`
	Size  int64  `json:"size,omitempty"`
	Stamp int64  `json:"stamp,omitempty"`
}

// StratTree lists the strategy source snapshot saved with a report: the strat_ directories and
// their content.
func (s *Service) StratTree(ctx context.Context, id int64) ([]FileNode, error) {
	btPath, err := s.ReportDir(ctx, id, "detail.json")
	if err != nil {
		return nil, fmt.Errorf("get backtest path failed: %w", err)
	}
	files := []FileNode{}
	err = filepath.Walk(btPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(btPath, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if first, _, _ := strings.Cut(rel, "/"); !strings.HasPrefix(first, "strat_") {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if info.IsDir() {
			files = append(files, FileNode{Path: rel + "/"})
		} else {
			files = append(files, FileNode{Path: rel, Size: info.Size(), Stamp: info.ModTime().UnixMilli()})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk directory failed: %w", err)
	}
	return files, nil
}

// ErrNotText marks a report file that is not text.
var ErrNotText = errors.New("report file is not text")

// StratText reads one text file of the strategy snapshot of a report.
func (s *Service) StratText(ctx context.Context, id int64, rel string) (string, error) {
	btPath, err := s.ReportDir(ctx, id, "detail.json")
	if err != nil {
		return "", err
	}
	filePath, err := FilePath(btPath, rel)
	if err != nil {
		return "", err
	}
	file, err := s.Layout().OpenReportFile(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	content, err := io.ReadAll(file)
	if err != nil {
		return "", err
	}
	if !textx.IsTextContent(content) {
		return "", ErrNotText
	}
	return string(content), nil
}

// Curve is the equity curve of a research backtest.
type Curve struct {
	Plots struct {
		Labels []string  `json:"labels"`
		Real   []float64 `json:"real"`
	} `json:"plots"`
	DailyEquity [][2]float64 `json:"dailyEquity"`
	// DailyReturns, AnnualDays and the AnnualReturn fields are detail.json's of the same name (opt.DetailExtras and
	// opt.BTResult): the observation-day returns [UTC day end ms, fraction] and the annualisation the backend
	// computed, so the UI shows them instead of recomputing. A report written before them leaves them null / zero.
	DailyReturns       [][2]float64 `json:"dailyReturns"`
	AnnualDays         float64      `json:"annualDays"`
	AnnualDaysSource   string       `json:"annualDaysSource"`
	AnnualReturnPct    *float64     `json:"annualReturnPct"`
	AnnualReturnDays   int          `json:"annualReturnDays"`
	AnnualReturnMethod string       `json:"annualReturnMethod"`
	AnnualReturnReason string       `json:"annualReturnReason"`
}

// Curve reads the equity curve of a finished, non-separate backtest; (nil, nil) means it has none.
func (s *Service) Curve(ctx context.Context, id int64) (*Curve, error) {
	task, err := s.BacktestTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if task.Status != ormu.BtStatusDone || Separate(task) {
		return nil, nil
	}
	dirs, err := s.Layout().ReportDirs(task)
	if err != nil || len(dirs) == 0 {
		return nil, err
	}
	root, err := os.OpenRoot(FirstDir(dirs, "detail.json"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open("detail.json")
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var curve Curve
	if err := json.NewDecoder(file).Decode(&curve); err != nil {
		return nil, err
	}
	return &curve, nil
}

// OpenHTML opens the assets.html or enters.html page of a task's report.
func (s *Service) OpenHTML(ctx context.Context, id int64, kind string) (*os.File, error) {
	var name string
	switch kind {
	case "assets", "enters":
		name = kind + ".html"
	default:
		return nil, &ArgError{"type", fmt.Sprintf("invalid type: %s", kind)}
	}
	dir, err := s.ReportDir(ctx, id, name)
	if err != nil {
		return nil, fmt.Errorf("get backtest path failed: %w", err)
	}
	file, err := s.Layout().OpenReportFile(filepath.Join(dir, name))
	if err != nil {
		return nil, fmt.Errorf("read html file failed: %w", err)
	}
	return file, nil
}

// MergedAssets merges the assets pages of several backtests into one comparison page.
func (s *Service) MergedAssets(ctx context.Context, ids []int64) ([]byte, error) {
	files := make(map[string]string, len(ids))
	for _, id := range ids {
		task, err := s.Task(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("query task %v failed: %w", id, err)
		}
		if task.Path == "" {
			continue
		}
		dirs, err := s.Layout().ReportDirs(task)
		if err != nil {
			return nil, err
		}
		path := filepath.Join(FirstDir(dirs, "assets.html"), "assets.html")
		if !fsx.Exists(path) {
			return nil, &ArgError{"ids", fmt.Sprintf("assets.html not found for id %d, path: %s", id, path)}
		}
		files[path] = strconv.FormatInt(id, 10)
	}
	tmp, err := os.CreateTemp("", "ban_merge_assets")
	if err != nil {
		return nil, err
	}
	tmp.Close()
	defer os.Remove(tmp.Name())
	if mergeErr := optools.MergeAssetsHtml(tmp.Name(), files, nil, true); mergeErr != nil {
		return nil, mergeErr
	}
	return os.ReadFile(tmp.Name())
}
