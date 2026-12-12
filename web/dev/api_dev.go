package dev

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"mime"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	utils2 "github.com/banbox/banexg/utils"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"

	"github.com/banbox/banbot/core"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

// FileNode 表示文件树的节点
type FileNode struct {
	Path  string `json:"path"`            // 相对路径
	Size  int64  `json:"size,omitempty"`  // 文件大小（文件夹时忽略）
	Stamp int64  `json:"stamp,omitempty"` // 最后修改时间戳（文件夹时忽略）
}

func (s *DevServer) RegAPI(api fiber.Router) {
	s.regOnboardingAPI(api)
	s.regSetupConfigAPI(api)
	s.regConnectAPI(api)
	if s.setupOnly {
		return
	}
	api.Get("/ws", websocket.New(s.onWsDev))
	api.Get("/strat_tree", s.getStratTree)
	api.Get("/palette", s.getPalette)
	api.Get("/bt_tasks", s.getBtTasks)
	api.Get("/bt_options", s.getBtOptions)
	api.Get("/symbol_info", s.getSymbolInfo)
	api.Get("/symbol_gaps", s.getSymbolGaps)
	api.Get("/symbol_data", s.getSymbolData)
	api.Get("/series_ranges", s.getSeriesRanges)
	api.Post("/file_op", s.handleFileOp)
	api.Post("/new_strat", s.handleNewStrat)
	api.Get("/text", s.getText)
	api.Get("/texts", s.getTexts)
	api.Post("/save_text", s.saveText)
	api.Get("/build_envs", getBuildEnvs)
	api.Post("/build", s.handleBuild)
	api.Get("/logs", s.getLogs)
	api.Get("/available_strats", getAvailableStrats)
	api.Get("/strategy_catalog", getStrategyCatalog)
	api.Post("/factor_params_draft", handleFactorParamsDraft)
	s.regFactorResearchAPI(api)
	api.Post("/backtest_preflight", s.handleBacktestPreflight)
	api.Post("/run_backtest", s.handleRunBacktest)
	api.Get("/bt_detail", s.getBtDetail)
	api.Get("/bt_orders", s.getBtOrders)
	api.Get("/bt_signals", s.getBtSignals)
	api.Get("/bt_order_lifecycle", s.getBacktestOrderLifecycle)
	api.Get("/bt_config", s.getBtConfig)
	api.Get("/bt_logs", s.getBtLogs)
	api.Get("/bt_html", s.getBtHtml)
	api.Get("/bt_strat_tree", s.getBtStratTree)
	api.Get("/bt_strat_text", s.getBtStratText)
	api.Get("/symbols", s.getSymbolsHandler)
	api.Post("/data_tools", s.handleDataTools)
	api.Get("/download", s.handleDownload)
	api.Get("/compare_assets", s.getCompareAssets)
	api.Post("/update_note", s.handleUpdateNote)
	api.Post("/del_bt_reports", s.delBacktestReports)
	s.regFactorReportAPI(api)
	s.regBtExtAPI(api)
	s.regOptimizeAPI(api)
	s.regAgentAPI(api)
	s.regScriptAPI(api)
	s.regTaskCenterAPI(api)
	s.regDeployAPI(api)
	s.regPackageAPI(api)
	api.Get("/download_task", s.getDownloadTask)
	api.Get("/data_source_capabilities", sameOriginDataDiagnostic(s.getDataSourceCapabilities))
	api.Get("/data_series_diagnostics", sameOriginDataDiagnostic(s.getDataSeriesDiagnostics))
	api.Post("/data_series_download", sameOriginDataDiagnostic(s.handleDataSeriesDownload))
	api.Get("/data_derived_diagnostics", sameOriginDataDiagnostic(s.getDataDerivedDiagnostics))
	api.Get("/data_audit_reports", sameOriginDataDiagnostic(s.getDataAuditReports))
	api.Get("/data_audit_report", sameOriginDataDiagnostic(s.getDataAuditReport))
}

func (s *DevServer) onWsDev(c *websocket.Conn) {
	s.wsMu.Lock()
	if s.stopped.Load() {
		s.wsMu.Unlock()
		_ = c.NetConn().SetDeadline(time.Now())
		_ = c.Close()
		return
	}
	s.wg.Add(1)
	s.wsMu.Unlock()
	defer s.wg.Done()
	client := s.NewWsClient(c)
	if client.closed.Load() {
		return
	}
	client.HandleForever()
}

func (s *DevServer) getStratTree(c *fiber.Ctx) error {
	result, err := s.strategyTree()
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": result})
}

// handleFileOp 处理文件操作请求
func (s *DevServer) handleFileOp(c *fiber.Ctx) error {
	type FileOp struct {
		Op     string `json:"op"`
		Path   string `json:"path"`
		Target string `json:"target,omitempty"`
	}
	var op = new(FileOp)
	if err := base.VerifyArg(c, op, base.ArgBody); err != nil {
		return err
	}

	s.fileOpMu.Lock()
	defer s.fileOpMu.Unlock()
	baseDir, err := s.getRootDir()
	if err != nil {
		return err
	}
	baseDir, err = filepath.EvalSymlinks(baseDir)
	if err != nil {
		return err
	}
	srcPath, err := s.editorFileOpPath(baseDir, filepath.Join(baseDir, op.Path), false)
	if err != nil {
		return err
	}
	// rename/cut/delete must not act on the root dir itself
	if srcPath == filepath.Clean(baseDir) && (op.Op == "rename" || op.Op == "cut" || op.Op == "delete") {
		return fiber.NewError(fiber.StatusBadRequest, "cannot modify root dir")
	}
	var targetPath string
	switch op.Op {
	case "newFile", "newFolder":
		targetPath = filepath.Join(srcPath, op.Target)
	case "rename":
		targetPath = filepath.Join(filepath.Dir(srcPath), op.Target)
	case "cut", "copy":
		targetPath = filepath.Join(baseDir, op.Target, filepath.Base(srcPath))
	}
	switch op.Op {
	case "rename", "cut", "copy", "delete":
		if _, err := s.editorFileOpPath(baseDir, srcPath, true); err != nil {
			return err
		}
	}
	if targetPath != "" {
		targetPath, err = s.editorFileOpPath(baseDir, targetPath, true)
		if err != nil {
			return err
		}
	}
	if op.Op == "copy" || op.Op == "cut" {
		if pathWithin(targetPath, srcPath) {
			return fiber.NewError(fiber.StatusBadRequest, "target is inside source")
		}
		if err := s.checkEditorCopyPaths(baseDir, srcPath, targetPath); err != nil {
			return err
		}
	}

	switch op.Op {
	case "newFile":
		file, err := os.Create(targetPath)
		if err != nil {
			return err
		}
		file.Close()

	case "newFolder":
		if err = os.MkdirAll(targetPath, 0755); err != nil {
			return err
		}

	case "rename":
		if err = os.Rename(srcPath, targetPath); err != nil {
			return err
		}

	case "cut":
		if err = utils.MovePath(srcPath, targetPath); err != nil {
			return err
		}

	case "copy":
		if err = utils.CopyDir(srcPath, targetPath); err != nil {
			return err
		}

	case "delete":
		if err = os.RemoveAll(srcPath); err != nil {
			return err
		}

	default:
		return fmt.Errorf("unsupport operation: %s", op.Op)
	}

	return c.JSON(fiber.Map{
		"code": 200,
	})
}

func (s *DevServer) handleNewStrat(c *fiber.Ctx) error {
	type NewStratArgs struct {
		Folder        string `json:"folder" validate:"required"`
		Name          string `json:"name" validate:"required"`
		AgentScaffold bool   `json:"agent_scaffold"`
	}

	var args = new(NewStratArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}
	err := s.makeNewStrat(args.Folder, args.Name, args.AgentScaffold)
	if err != nil {
		return err
	}

	return c.JSON(fiber.Map{
		"code": 200,
	})
}

func (s *DevServer) parsePath(curPath string) (string, error) {
	if curPath == "" {
		return "", nil
	}
	if strings.HasPrefix(curPath, "$") || strings.HasPrefix(curPath, "@") {
		curPath = s.ParsePath(curPath)
		if s != nil && s.Data != nil && s.Data.Config != nil && s.Data.Config.DataDir != "" &&
			!pathWithin(curPath, filepath.Clean(s.Data.Config.DataDir)) {
			return "", fmt.Errorf("path escapes data dir: %q", curPath)
		}
	} else {
		baseDir, err := s.getRootDir()
		if err != nil {
			return "", err
		}
		curPath = filepath.Join(baseDir, curPath)
		if !pathWithin(curPath, filepath.Clean(baseDir)) {
			return "", fmt.Errorf("path escapes root dir: %q", curPath)
		}
	}
	if inPrivateDeployDir(curPath, s.DataDir()) {
		return "", fmt.Errorf("managed deployment files are private")
	}
	return curPath, nil
}

// prepareBacktestConfigFiles snapshots all configuration inputs for one Web
// request into a private temporary directory. The editor commonly sends
// @config.yml, which normally resolves to the shared data directory; writing
// there before parsing lets concurrent requests overwrite one another. The
// returned paths are absolute and can be passed directly to config.GetConfig.
func (s *DevServer) prepareBacktestConfigFiles(configs map[string]string, paths []string) (string, []string, error) {
	tempDir, err := os.MkdirTemp("", "banbot-web-config-")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() {
		_ = os.RemoveAll(tempDir)
	}

	pathTargets := make(map[string]string, len(configs)+len(paths))
	targetOwners := make(map[string]string, len(configs)+len(paths))
	targetOwnerKeys := make(map[string]string, len(configs)+len(paths))
	for rawPath, text := range configs {
		if strings.TrimSpace(text) == "" {
			continue
		}
		relPath, pathErr := backtestConfigTempPath(rawPath)
		if pathErr != nil {
			cleanup()
			return "", nil, pathErr
		}
		key := backtestConfigKey(rawPath)
		if owner := targetOwners[relPath]; owner != "" &&
			(owner != rawPath || targetOwnerKeys[relPath] != key) {
			cleanup()
			return "", nil, fmt.Errorf("configuration paths %q and %q resolve to the same temporary file", owner, rawPath)
		}
		targetOwners[relPath] = rawPath
		targetOwnerKeys[relPath] = key
		target := filepath.Join(tempDir, relPath)
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			cleanup()
			return "", nil, err
		}
		data, pathErr := s.backtestConfigContents(rawPath, []byte(text))
		if pathErr != nil {
			cleanup()
			return "", nil, pathErr
		}
		if err := os.WriteFile(target, data, 0644); err != nil {
			cleanup()
			return "", nil, err
		}
		pathTargets[key] = target
	}

	resolved := make([]string, 0, len(paths))
	for _, rawPath := range paths {
		if target := pathTargets[backtestConfigKey(rawPath)]; target != "" {
			resolved = append(resolved, target)
			continue
		}
		source, pathErr := s.parsePath(rawPath)
		if pathErr != nil {
			cleanup()
			return "", nil, pathErr
		}
		data, readErr := os.ReadFile(source)
		if readErr != nil {
			cleanup()
			return "", nil, readErr
		}
		data, readErr = s.backtestConfigContents(rawPath, data)
		if readErr != nil {
			cleanup()
			return "", nil, readErr
		}
		relPath, relErr := backtestConfigTempPath(rawPath)
		if relErr != nil {
			cleanup()
			return "", nil, relErr
		}
		key := backtestConfigKey(rawPath)
		if owner := targetOwners[relPath]; owner != "" &&
			(owner != rawPath || targetOwnerKeys[relPath] != key) {
			cleanup()
			return "", nil, fmt.Errorf("configuration paths %q and %q resolve to the same temporary file", owner, rawPath)
		}
		targetOwners[relPath] = rawPath
		targetOwnerKeys[relPath] = key
		target := filepath.Join(tempDir, relPath)
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			cleanup()
			return "", nil, err
		}
		if _, statErr := os.Stat(target); os.IsNotExist(statErr) {
			if err := os.WriteFile(target, data, 0644); err != nil {
				cleanup()
				return "", nil, err
			}
		} else if statErr != nil {
			cleanup()
			return "", nil, statErr
		}
		pathTargets[key] = target
		resolved = append(resolved, target)
	}
	return tempDir, resolved, nil
}

func backtestConfigTempPath(rawPath string) (string, error) {
	path := strings.TrimSpace(rawPath)
	if path == "" {
		return "", fmt.Errorf("configuration path is empty")
	}
	if path[0] == '$' || path[0] == '@' {
		path = strings.TrimLeft(path[1:], "\\/")
	}
	path = filepath.Clean(filepath.FromSlash(path))
	if path == "." || path == ".." || strings.HasPrefix(path, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("configuration path escapes temporary directory: %q", rawPath)
	}
	if filepath.IsAbs(path) {
		path = filepath.Base(path)
	}
	if path == "" || path == "." {
		return "", fmt.Errorf("configuration path is invalid: %q", rawPath)
	}
	return path, nil
}

func backtestConfigKey(rawPath string) string {
	path := strings.TrimSpace(rawPath)
	if path != "" && (path[0] == '$' || path[0] == '@') {
		path = strings.TrimLeft(path[1:], "\\/")
	}
	return filepath.Clean(filepath.FromSlash(path))
}

// Private request copies must retain advanced paths' original file bases.
// Only the copy is normalized; the user's file and expressions stay intact.
func (s *DevServer) backtestConfigContents(rawPath string, raw []byte) ([]byte, error) {
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	source := rawPath
	if !filepath.IsAbs(source) {
		var err error
		source, err = s.parsePath(rawPath)
		if err != nil {
			return nil, err
		}
	}
	changed := false
	var walk func(string, any, bool) error
	walk = func(path string, value any, factorPolicy bool) error {
		switch item := value.(type) {
		case map[string]any:
			for key, child := range item {
				field := key
				if path != "" {
					field = path + "." + key
				}
				text, ok := child.(string)
				if ok && webAdvancedConfigPath(field) && (!strings.HasPrefix(field, "run_policy[") || factorPolicy) {
					expanded := os.ExpandEnv(text)
					if expanded != "" && expanded != ":memory:" && !filepath.IsAbs(expanded) && !strings.HasPrefix(expanded, "$") && !strings.HasPrefix(expanded, "@") {
						resolved, err := filepath.Abs(filepath.Join(filepath.Dir(source), expanded))
						if err != nil {
							return err
						}
						item[key], changed = resolved, true
					}
				}
				if err := walk(field, child, factorPolicy); err != nil {
					return err
				}
			}
		case []any:
			for _, child := range item {
				isFactor := factorPolicy
				if path == "run_policy" {
					policy, _ := child.(map[string]any)
					isFactor = policy["engine"] == config.EngineFactor
				}
				if err := walk(path+"[]", child, isFactor); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk("", fields, false); err != nil {
		return nil, err
	}
	if !changed {
		return raw, nil
	}
	return yaml.Marshal(fields)
}

func webAdvancedConfigPath(path string) bool {
	return config.IsAdvancedPathField(path)
}

func (s *DevServer) loadBacktestRunSpec(paths []string) (*config.RunSpec, *config.Config, []byte, error) {
	spec, err := config.LoadRunSpec(&config.CmdArgs{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
	if err != nil {
		return nil, nil, nil, err
	}
	u := spec.Config()
	if len(u.RunPolicy) == 0 {
		return nil, nil, nil, errs.NewMsg(errs.CodeParamRequired, "run_policy is required")
	}
	if s.backtestPreflight != nil {
		if err := s.backtestPreflight(spec); err != nil {
			return nil, nil, nil, err
		}
	} else if slices.Contains(spec.Engines(), config.EngineFactor) {
		return nil, nil, nil, fmt.Errorf("unified backtest preflight is not configured")
	}
	// This view supplies task-list metadata only. The runnable config remains
	// the complete RunSpec and reaches the ordinary unified backtest command.
	cfg := backtestTaskConfig(spec)
	if slices.Contains(spec.Engines(), config.EngineTimeSeries) {
		if err := validateWebTimeSeriesBacktest(cfg); err != nil {
			return nil, nil, nil, err
		}
	}
	raw, exportErr := spec.EffectiveYAML(false)
	return spec, cfg, raw, exportErr
}

func backtestTaskConfig(spec *config.RunSpec) *config.Config {
	u := spec.Config()
	cfg := u.Root.Clone()
	cfg.RunPolicy = nil
	for _, policy := range u.RunPolicy {
		cfg.RunPolicy = append(cfg.RunPolicy, policy.RunPolicyConfig.Clone())
	}
	return cfg
}

// Retain the Web TS profile without imposing it on factor-only research.
func validateWebTimeSeriesBacktest(cfg *config.Config) error {
	if cfg.TimeRange == nil || cfg.TimeRange.StartMS == 0 || cfg.TimeRange.EndMS == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "time_range is required")
	}
	if len(cfg.WalletAmounts) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "wallet_amounts is required")
	}
	if cfg.StakeAmount == 0 && cfg.StakePct == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "stake_amount or stake_pct is required")
	}
	if len(cfg.Markets) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "markets is required")
	}
	if len(cfg.QuoteCurrencies()) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "base_currency or a market quote is required")
	}
	if cfg.Database == nil || cfg.Database.Url == "" {
		return errs.NewMsg(errs.CodeParamRequired, "database.url is required")
	}
	return nil
}

func (s *DevServer) getText(c *fiber.Ctx) error {
	type textArgs struct {
		Path string `query:"path" validate:"required"`
	}
	args := new(textArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}
	result, err := s.readEditorText(args.Path)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

func textDigest(content []byte) string {
	digest := sha256.Sum256(content)
	return hex.EncodeToString(digest[:])
}

func (s *DevServer) getTexts(c *fiber.Ctx) error {
	type TextArgs struct {
		Paths []string `query:"paths" validate:"required"`
	}

	var args = new(TextArgs)
	err := base.VerifyArg(c, args, base.ArgQuery)
	if err != nil {
		return err
	}

	contents := make(map[string]string)
	var realPath string
	for _, path := range args.Paths {
		realPath, err = s.parsePath(path)
		if err != nil {
			return err
		}
		if !utils.Exists(realPath) {
			continue
		}

		content, err2 := utils.ReadTextFile(realPath)
		if err2 != nil {
			return err2
		}
		contents[path] = content
	}

	return c.JSON(contents)
}

func (s *DevServer) saveText(c *fiber.Ctx) error {
	args := new(editorSaveArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}
	result, err := s.writeEditorText(args)
	if failure, ok := err.(*editorError); ok {
		return c.Status(failure.status).JSON(fiber.Map{"msg": failure.message})
	}
	if err != nil {
		return err
	}
	return c.JSON(result)
}

// handleBuild 处理编译请求
func (s *DevServer) handleBuild(c *fiber.Ctx) error {
	args := new(editorBuildArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}
	result, err := s.buildStrategy(c.UserContext(), args)
	if failure, ok := err.(*editorError); ok {
		body := fiber.Map{"msg": failure.message}
		if id, ok := result["task_id"]; ok {
			body["data"] = fiber.Map{"task_id": id}
		}
		return c.Status(failure.status).JSON(body)
	}
	if err != nil {
		return err
	}
	return c.JSON(result)
}

func (s *DevServer) getLogs(c *fiber.Ctx) error {
	type LogArgs struct {
		End   int64 `query:"end"`
		Limit int64 `query:"limit" validate:"gte=0,lte=1048576"` // bytes
	}

	var args = new(LogArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	if s.Data == nil || s.Data.Core == nil || s.Data.Core.LogFile == "" {
		return c.JSON(fiber.Map{"code": 400, "msg": "no log file"})
	}
	data, pos, err := utils.ReadFileTail(s.Data.Core.LogFile, args.Limit, args.End)
	if err != nil {
		return err
	}

	return c.JSON(fiber.Map{
		"data":  string(data),
		"start": pos,
	})
}

// getBtTasks 获取回测任务列表
func (s *DevServer) getBtTasks(c *fiber.Ctx) error {

	var args = new(backtestListArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	result, err := s.listBacktests(c.UserContext(), args)
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": result})
}

type assetChartDataset struct {
	Label string    `json:"label"`
	Data  []float64 `json:"data"`
}

type assetChartData struct {
	Labels   []string            `json:"labels"`
	Datasets []assetChartDataset `json:"datasets"`
}

// appendTaskAssets adds the card curves of a finished task. The list reads the compact
// card.json written with the report; tasks from before it existed are parsed from
// assets.html once and the result is cached as card.json.
func (s *DevServer) appendTaskAssets(task *ormu.Task, taskMap map[string]interface{}) {
	if task == nil || task.Path == "" || task.Status < int64(ormu.BtStatusDone) {
		return
	}
	reportDirs, err := s.taskReportDirs(task)
	if err != nil {
		return
	}
	reals, used := loadTaskCard(reportDirs)
	if len(reals) == 0 {
		return
	}
	taskMap["reals"] = reals
	if len(used) > 0 {
		taskMap["used"] = used
	}
}

func loadTaskCard(reportDirs []string) (reals, used []float64) {
	for _, dir := range reportDirs {
		if card, err := opt.ReadCard(dir); err == nil && len(card.Reals) > 0 {
			return card.Reals, card.Used
		}
	}
	reportDir := firstReportDir(reportDirs, "assets.html")
	assetPath := filepath.Join(reportDir, "assets.html")
	if reportDir == "" || !utils.Exists(assetPath) {
		return nil, nil
	}
	reals, used, err := readAssetLines(assetPath, opt.CardPoints)
	if err != nil || len(reals) == 0 {
		return nil, nil
	}
	_ = opt.WriteCard(reportDir, opt.Card{Reals: reals, Used: used})
	return reals, used
}

func readAssetLines(file string, maxPoints int) ([]float64, []float64, error) {
	content, err := os.ReadFile(file)
	if err != nil {
		return nil, nil, err
	}
	text := string(content)
	start := strings.Index(text, "chartData = ")
	keyLen := len("chartData = ")
	if start < 0 {
		start = strings.Index(text, "chartData=")
		keyLen = len("chartData=")
	}
	if start < 0 {
		return nil, nil, fmt.Errorf("chart data not found")
	}
	start += keyLen
	end := strings.Index(text[start:], "\n")
	if end < 0 {
		end = strings.Index(text[start:], ";")
	}
	if end < 0 {
		end = strings.Index(text[start:], "</script>")
	}
	if end < 0 {
		return nil, nil, fmt.Errorf("chart data not terminated")
	}
	jsonStr := strings.TrimSpace(text[start : start+end])

	var data assetChartData
	if err := utils2.UnmarshalString(jsonStr, &data, utils2.JsonNumDefault); err != nil {
		return nil, nil, err
	}

	var reals []float64
	var used []float64
	for _, ds := range data.Datasets {
		switch ds.Label {
		case "Real":
			reals = ds.Data
		case "Available":
			used = ds.Data
		}
	}
	if len(reals) == 0 && len(data.Datasets) > 0 {
		reals = data.Datasets[0].Data
	}

	reals = opt.DownsampleSeries(reals, maxPoints)
	used = opt.DownsampleSeries(used, maxPoints)
	return reals, used, nil
}

// getBtOptions 获取回测选项列表
func (s *DevServer) getBtOptions(c *fiber.Ctx) error {
	qu, conn, err2 := s.Conn()
	if err2 != nil {
		return err2
	}
	defer conn.Close()

	options, err := qu.GetTaskOptions(context.Background())
	if err != nil {
		return err
	}

	// 处理策略列表
	stratMap := make(map[string]int)
	for _, o := range options {
		strats := strings.Split(o.Strats, ",")
		for _, s := range strats {
			if s = strings.TrimSpace(s); s != "" {
				oldNum, _ := stratMap[s]
				stratMap[s] = oldNum + 1
			}
		}
	}
	strats := make([]core.StrVal[int], 0, len(stratMap))
	for s, v := range stratMap {
		strats = append(strats, core.StrVal[int]{
			Str: s, Val: v,
		})
	}
	sort.Slice(strats, func(i, j int) bool {
		return strats[i].Val > strats[j].Val
	})

	// 处理周期列表
	periodMap := make(map[string]int)
	for _, o := range options {
		periods := strings.Split(o.Periods, ",")
		for _, p := range periods {
			if p = strings.TrimSpace(p); p != "" {
				periodMap[p] = utils2.TFToSecs(p)
			}
		}
	}
	periods := make([]string, 0, len(periodMap))
	for p := range periodMap {
		periods = append(periods, p)
	}
	sort.SliceStable(periods, func(i, j int) bool {
		return periodMap[periods[i]] < periodMap[periods[j]]
	})

	// 处理日期范围
	dateMap := make(map[string]bool)
	for _, o := range options {
		if o.StartAt > 0 && o.StopAt > 0 {
			// The browser sends this string back as a UTC task filter.
			startStr := btime.ToDateStr(o.StartAt, "20060102")
			stopStr := btime.ToDateStr(o.StopAt, "20060102")
			dateRange := fmt.Sprintf("%s-%s", startStr, stopStr)
			dateMap[dateRange] = true
		}
	}
	dates := make([]string, 0, len(dateMap))
	for d := range dateMap {
		dates = append(dates, d)
	}
	sort.Strings(dates)

	return c.JSON(fiber.Map{
		"strats":  strats,
		"periods": periods,
		"ranges":  dates,
	})
}

func getAvailableStrats(c *fiber.Ctx) error {
	strategies, err := availableStrategies(c.UserContext())
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": strategies})
}

// handleRunBacktest 处理回测请求
func (s *DevServer) handleRunBacktest(c *fiber.Ctx) error {
	args := new(runBacktestArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}
	resolved, err := s.draftSecrets.resolve(c, args.Configs, args.Paths)
	if err != nil {
		return err
	}
	task, err := s.submitBacktest(c.UserContext(), args, nil)
	if err != nil {
		if resolved {
			return backtestDraftSubmitError(err)
		}
		return err
	}
	return c.JSON(fiber.Map{"code": 200, "data": task.Path})
}

// getBtPath 获取回测输出目录
func (s *DevServer) getBtPath(taskID int64) (string, error) {
	qu, conn, err2 := s.Conn()
	if err2 != nil {
		return "", err2
	}
	defer conn.Close()
	task, err := qu.GetTask(context.Background(), taskID)
	if err != nil {
		return "", fmt.Errorf("query task failed: %v", err)
	}
	return s.taskBaseDir(task)
}

func (s *DevServer) getBtReportPath(taskID int64, marker string) (string, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return "", connErr
	}
	defer conn.Close()
	task, queryErr := qu.GetTask(context.Background(), taskID)
	if queryErr != nil {
		return "", fmt.Errorf("query task failed: %v", queryErr)
	}
	dirs, pathErr := s.taskReportDirs(task)
	if pathErr != nil {
		return "", pathErr
	}
	return firstReportDir(dirs, marker), nil
}

// parseBtResult 解析回测结果
func parseBtResult(path string) (*opt.BTResult, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read file failed: %v", err)
	}
	var res = new(opt.BTResult)
	err = utils2.Unmarshal(data, res, utils2.JsonNumAuto)
	if err != nil {
		return nil, fmt.Errorf("unmarshal json failed: %v", err)
	}
	return res, nil
}

// getBtDetail 获取回测详情
func (s *DevServer) getBtDetail(c *fiber.Ctx) error {
	var args = new(backtestTaskArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	result, err := s.backtestSummary(c.UserContext(), args)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

// getBtOrders 获取回测订单
func (s *DevServer) getBtOrders(c *fiber.Ctx) error {
	var args = new(backtestOrderArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	result, err := s.backtestOrders(c.UserContext(), args)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

// getBtConfig 获取回测配置
func (s *DevServer) getBtConfig(c *fiber.Ctx) error {
	type ConfigArgs struct {
		TaskID int64 `query:"task_id" validate:"required"`
	}
	var args = new(ConfigArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	btPath, err := s.getBtPath(args.TaskID)
	if err != nil {
		return fmt.Errorf("get backtest path failed: %v", err)
	}

	// 读取config.yml
	configPath := filepath.Join(btPath, "config.yml")
	if !utils.Exists(configPath) {
		btPath, err = s.getBtReportPath(args.TaskID, "config.yml")
		if err != nil {
			return fmt.Errorf("get backtest path failed: %v", err)
		}
		configPath = filepath.Join(btPath, "config.yml")
	}
	baseDir, err := filepath.Abs(s.DataDir())
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(baseDir, configPath)
	if err != nil {
		return err
	}
	content, err := readReportSnapshot(baseDir, rel)
	if err != nil {
		return fmt.Errorf("read config file failed: %v", err)
	}

	return c.JSON(fiber.Map{
		"data": string(content),
	})
}

// getBtHtml 获取回测HTML报告
func (s *DevServer) getBtHtml(c *fiber.Ctx) error {
	type HtmlArgs struct {
		TaskID int64  `query:"task_id" validate:"required"`
		Type   string `query:"type" validate:"required"` // assets 或 enters
	}
	var args = new(HtmlArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	marker := "assets.html"
	if args.Type == "enters" {
		marker = "enters.html"
	}
	btPath, err := s.getBtReportPath(args.TaskID, marker)
	if err != nil {
		return fmt.Errorf("get backtest path failed: %v", err)
	}

	var htmlPath string
	if args.Type == "assets" {
		htmlPath = filepath.Join(btPath, "assets.html")
	} else if args.Type == "enters" {
		htmlPath = filepath.Join(btPath, "enters.html")
	} else {
		return fmt.Errorf("invalid type: %s", args.Type)
	}

	file, err := s.openBacktestReportFile(htmlPath)
	if err != nil {
		return fmt.Errorf("read html file failed: %v", err)
	}
	c.Set("Content-Type", "text/html")
	return c.SendStream(file)
}

func (s *DevServer) openBacktestReportFile(path string) (*os.File, error) {
	baseDir, err := filepath.Abs(s.DataDir())
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(baseDir, path)
	if err != nil {
		return nil, err
	}
	return openWorkspaceFile(baseDir, rel)
}

// getBtStratTree 获取回测策略代码文件树
func (s *DevServer) getBtStratTree(c *fiber.Ctx) error {
	type TreeArgs struct {
		TaskID int64 `query:"task_id" validate:"required"`
	}
	var args = new(TreeArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	btPath, err := s.getBtReportPath(args.TaskID, "detail.json")
	if err != nil {
		return fmt.Errorf("get backtest path failed: %v", err)
	}

	var files []FileNode
	err = filepath.Walk(btPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		// 只处理strat_开头的目录及其内容
		relPath, err := filepath.Rel(btPath, path)
		if err != nil {
			return err
		}
		relPath = strings.ReplaceAll(relPath, "\\", "/")

		parts := strings.Split(relPath, "/")
		if len(parts) > 0 && !strings.HasPrefix(parts[0], "strat_") && parts[0] != "." {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		if relPath == "." {
			return nil
		}

		if info.IsDir() {
			files = append(files, FileNode{
				Path: relPath + "/",
			})
		} else {
			files = append(files, FileNode{
				Path:  relPath,
				Size:  info.Size(),
				Stamp: info.ModTime().UnixMilli(),
			})
		}

		return nil
	})

	if err != nil {
		return fmt.Errorf("walk directory failed: %v", err)
	}

	return c.JSON(fiber.Map{
		"code": 200,
		"data": files,
	})
}

func (s *DevServer) getBtStratText(c *fiber.Ctx) error {
	type TextArgs struct {
		TaskID int64  `query:"task_id" validate:"required"`
		Path   string `query:"path" validate:"required"`
	}

	var args = new(TextArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	btPath, err := s.getBtReportPath(args.TaskID, "detail.json")
	if err != nil {
		return err
	}

	filePath, pathErr := reportFilePath(btPath, args.Path)
	if pathErr != nil {
		return pathErr
	}
	file, err := s.openBacktestReportFile(filePath)
	if err != nil {
		return err
	}
	defer file.Close()
	content, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	if !utils.IsTextContent(content) {
		return fiber.NewError(fiber.StatusBadRequest, "report file is not text")
	}

	return c.JSON(fiber.Map{
		"data": string(content),
	})
}

// GetSymbolsHandler 获取交易品种列表
func (s *DevServer) getSymbolsHandler(c *fiber.Ctx) error {

	var args = new(symbolListArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	result, err := s.listSymbols(c.UserContext(), args)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

// getSymbolInfo 获取品种详情
func (s *DevServer) getSymbolInfo(c *fiber.Ctx) error {
	type SymbolArgs struct {
		ID int32 `query:"id" validate:"required"`
	}
	var args = new(SymbolArgs)
	if err_ := base.VerifyArg(c, args, base.ArgQuery); err_ != nil {
		return err_
	}

	// the sid names the instrument, the instrument its market: no venue is selected by the client
	deps, err := s.dataForSID(args.ID)
	if err != nil {
		return err
	}
	// 获取品种信息
	symbols := deps.Symbols
	if symbols == nil {
		return fmt.Errorf("dev server symbol state is required")
	}
	symbol := symbols.BySID(args.ID)
	if symbol == nil {
		return fmt.Errorf("symbol not found: %d", args.ID)
	}

	// 获取K线信息
	sess, conn, err := dataConnFor(c.Context(), deps)
	if err != nil {
		return err
	}
	defer conn.Release()
	sranges, err_ := sess.ListSRangesBySid(context.Background(), args.ID)
	if err_ != nil {
		return err_
	}

	// 获取复权因子
	var adjFactors []*orm.AdjInfo
	if symbol.Combined {
		var err *errs.Error
		adjFactors, err = sess.GetAdjs(args.ID)
		if err != nil {
			return err
		}
	}

	return c.JSON(fiber.Map{
		"symbol":     base.NewSymbolView(symbols, symbol),
		"sranges":    sranges,
		"adjFactors": adjFactors,
	})
}

// getSymbolGaps 获取品种空洞数据
func (s *DevServer) getSymbolGaps(c *fiber.Ctx) error {
	type GapsArgs struct {
		ID        int32  `query:"id" validate:"required"`
		TimeFrame string `query:"tf"`
		StartMS   int64  `query:"start"`
		EndMS     int64  `query:"end"`
		Offset    int    `query:"offset"`
		Limit     int    `query:"limit" validate:"gte=0,lte=1000"`
	}
	var args = new(GapsArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	if args.Limit <= 0 {
		args.Limit = 20
	}

	// 查询范围数据（has_data=false表示空洞/无数据区间）
	// the sid names the instrument, the instrument its market: no venue is selected by the client
	deps, err := s.dataForSID(args.ID)
	if err != nil {
		return err
	}
	sess, conn, err := dataConnFor(c.Context(), deps)
	if err != nil {
		return err
	}
	defer conn.Release()
	// bars are stored per instrument family and stored timeframe (bar_<family>_<tf>)
	ins := deps.Symbols.BySID(args.ID)
	if ins == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "unknown symbol id %d", args.ID)
	}
	storageTF, tfErr := orm.PhysicalKlineStorageTimeframe(args.TimeFrame)
	if tfErr != nil {
		return tfErr
	}
	hasData := false
	ranges, total, err2 := sess.FindSRanges(orm.FindSRangesArgs{
		Sid:       args.ID,
		Table:     ins.BarTable(storageTF),
		TimeFrame: storageTF,
		Start:     args.StartMS,
		Stop:      args.EndMS,
		Offset:    args.Offset,
		Limit:     args.Limit,
		HasData:   &hasData,
	})
	if err2 != nil {
		return err2
	}

	return c.JSON(fiber.Map{
		"data":  ranges,
		"total": total,
	})
}

// getSymbolData 获取品种K线数据
func (s *DevServer) getSymbolData(c *fiber.Ctx) error {
	type DataArgs struct {
		ID        int32  `query:"id" validate:"required"`
		TimeFrame string `query:"tf" validate:"required"`
		StartMS   int64  `query:"start"`
		EndMS     int64  `query:"end"`
		Limit     int    `query:"limit" validate:"gte=0,lte=5000"`
	}
	var args = new(DataArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	if args.Limit <= 0 {
		args.Limit = 100
	}
	if args.StartMS <= 0 && args.EndMS <= 0 {
		args.StartMS = core.MSMinStamp
	}

	// the sid names the instrument, the instrument its market: no venue is selected by the client
	deps, err := s.dataForSID(args.ID)
	if err != nil {
		return err
	}
	sess, conn, err := dataConnFor(c.Context(), deps)
	if err != nil {
		return err
	}
	defer conn.Release()

	// 查询K线数据
	symbols := deps.Symbols
	if symbols == nil {
		return fmt.Errorf("dev server symbol state is required")
	}
	exs := symbols.BySID(args.ID)
	data, err := sess.QuerySeries(exs, args.TimeFrame, args.StartMS, args.EndMS, args.Limit, false)
	if err != nil {
		return err
	}

	// 转换为float64数组
	result := make([][]float64, len(data))
	for i, row := range data {
		if row == nil {
			return errs.NewMsg(core.ErrInvalidBars, "series row is nil")
		}
		open, err_ := row.OpenValue()
		if err_ != nil {
			return errs.New(core.ErrInvalidBars, err_)
		}
		high, err_ := row.HighValue()
		if err_ != nil {
			return errs.New(core.ErrInvalidBars, err_)
		}
		low, err_ := row.LowValue()
		if err_ != nil {
			return errs.New(core.ErrInvalidBars, err_)
		}
		closeVal, err_ := row.CloseValue()
		if err_ != nil {
			return errs.New(core.ErrInvalidBars, err_)
		}
		volume, err_ := row.VolumeValue()
		if err_ != nil {
			return errs.New(core.ErrInvalidBars, err_)
		}
		result[i] = []float64{
			float64(row.TimeMS), open, high, low, closeVal, volume,
		}
	}

	return c.JSON(fiber.Map{
		"data": result,
	})
}

func (s *DevServer) getSeriesRanges(c *fiber.Ctx) error {
	var args dataCoverageArgs
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}

	result, err := s.dataCoverage(c.UserContext(), &args)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

// getBuildEnvs 获取Go支持的所有构建环境
func getBuildEnvs(c *fiber.Ctx) error {
	// 执行 go tool dist list 命令
	cmd := exec.Command("go", "tool", "dist", "list")
	output, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("execute command failed: %v", err)
	}

	// 将输出按行分割
	envs := strings.Split(strings.TrimSpace(string(output)), "\n")

	return c.JSON(fiber.Map{
		"data": envs,
	})
}

// handleDownload 处理文件下载请求
func (s *DevServer) handleDownload(c *fiber.Ctx) error {
	type DownloadArgs struct {
		Path string `query:"path" validate:"required"`
	}
	var args = new(DownloadArgs)
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}

	// 解析路径
	absPath, err := s.parsePath(args.Path)
	if err != nil {
		return err
	}

	baseDir := s.DataDir()
	if !strings.HasPrefix(args.Path, "$") && !strings.HasPrefix(args.Path, "@") {
		baseDir, err = s.getRootDir()
		if err != nil {
			return err
		}
	}
	baseDir, err = filepath.Abs(baseDir)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(baseDir, absPath)
	if err != nil {
		return fiber.ErrNotFound
	}
	file, err := openWorkspaceFile(baseDir, rel)
	if err != nil {
		return fiber.ErrNotFound
	}
	c.Set(fiber.HeaderContentDisposition, mime.FormatMediaType("attachment", map[string]string{"filename": filepath.Base(rel)}))
	c.Set(fiber.HeaderContentType, fiber.MIMEOctetStream)
	return c.SendStream(file)
}

func (s *DevServer) getCompareAssets(c *fiber.Ctx) error {
	ids := c.Query("ids")
	if ids == "" {
		return fiber.NewError(fiber.StatusBadRequest, "ids is required")
	}
	idList := strings.Split(ids, ",")
	if len(idList) < 2 {
		return fiber.NewError(fiber.StatusBadRequest, "at least 2 ids are required")
	}

	qu, conn, err2 := s.Conn()
	if err2 != nil {
		return err2
	}
	defer conn.Close()

	// 构建files参数
	files := make(map[string]string)
	for _, id := range idList {
		idVal, err := strconv.Atoi(id)
		if err != nil {
			return fmt.Errorf("task id must be int, current: %v", idVal)
		}
		task, err := qu.GetTask(context.Background(), int64(idVal))
		if err != nil {
			return fmt.Errorf("query task %v failed: %v", idVal, err)
		}
		if task.Path == "" {
			continue
		}
		reportDirs, pathErr := s.taskReportDirs(task)
		if pathErr != nil {
			return pathErr
		}
		reportDir := firstReportDir(reportDirs, "assets.html")
		path := filepath.Join(reportDir, "assets.html")
		if !utils.Exists(path) {
			return fiber.NewError(fiber.StatusBadRequest, fmt.Sprintf("assets.html not found for id %s, path: %s", id, path))
		}
		files[path] = id
	}

	// 创建临时文件
	file, err := os.CreateTemp("", "ban_merge_assets")
	if err != nil {
		return err
	}
	tmpFile := file.Name()
	defer os.Remove(tmpFile)

	err2 = opt.MergeAssetsHtml(tmpFile, files, nil, true)
	if err2 != nil {
		return err2
	}

	// 读取临时文件内容
	content, err_ := os.ReadFile(tmpFile)
	if err_ != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "read temp file failed")
	}

	// 设置响应头
	c.Set("Content-Type", "text/html")
	return c.Send(content)
}

func (s *DevServer) delBacktestReports(c *fiber.Ctx) error {
	type DelArgs struct {
		IDs    []int64  `json:"ids"`
		Hashes []string `json:"hashes"`
	}
	var args = new(DelArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}

	qu, conn, err2 := s.Conn()
	if err2 != nil {
		return err2
	}
	defer conn.Close()

	// 构建files参数
	files := make(map[string]bool)
	tasks := make([]int64, 0, len(args.IDs))
	taskIDs := make(map[int64]struct{}, len(args.IDs))
	failNum := 0
	for _, id := range args.IDs {
		task, err := qu.GetTask(context.Background(), id)
		if err != nil {
			failNum += 1
			s.logger().Error("query task fail", zap.Int64("id", id), zap.Error(err))
			continue
		}
		if _, seen := taskIDs[id]; !seen {
			tasks = append(tasks, id)
			taskIDs[id] = struct{}{}
		}
		if task.Path != "" {
			path, pathErr := s.taskBaseDir(task)
			if pathErr != nil {
				failNum++
				s.logger().Error("invalid backtest task path", zap.Int64("id", id), zap.String("path", task.Path), zap.Error(pathErr))
				continue
			}
			files[path] = utils.Exists(path)
		}
	}
	for _, hash := range args.Hashes {
		path, pathErr := s.taskBaseDir(&ormu.Task{Path: hash})
		if pathErr != nil {
			return fiber.NewError(fiber.StatusBadRequest, fmt.Sprintf("invalid backtest path: %v", pathErr))
		}
		files[path] = utils.Exists(path)
		rows, err := qu.FindTasks(context.Background(), ormu.FindTasksParams{
			Path: hash,
		})
		if err != nil {
			s.logger().Error("FindTasks by hash fail", zap.String("hash", hash), zap.Error(err))
			continue
		}
		for _, r := range rows {
			if _, seen := taskIDs[r.ID]; !seen {
				tasks = append(tasks, r.ID)
				taskIDs[r.ID] = struct{}{}
			}
		}
	}
	for path, exist := range files {
		if !exist {
			continue
		}
		err := utils.RemovePath(path, true)
		if err != nil {
			s.logger().Error("delete fail", zap.Error(err))
			failNum += 1
		}
	}
	if len(tasks) > 0 {
		err := qu.DelTasks(context.Background(), tasks)
		if err != nil {
			s.logger().Error("delete records fail", zap.Error(err))
		}
	}
	return c.JSON(fiber.Map{
		"success": len(files) - failNum,
		"fail":    failNum,
	})
}

// handleUpdateNote 处理更新回测任务备注的请求
func (s *DevServer) handleUpdateNote(c *fiber.Ctx) error {
	type UpdateNoteArgs struct {
		TaskID int64  `json:"taskId" validate:"required"`
		Note   string `json:"note"`
	}
	var args = new(UpdateNoteArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}

	qu, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()

	err_ := qu.SetTaskNote(context.Background(), ormu.SetTaskNoteParams{
		ID:   args.TaskID,
		Note: args.Note,
	})
	if err_ != nil {
		return fmt.Errorf("update task note failed: %v", err_)
	}

	return c.JSON(fiber.Map{
		"code": 200,
	})
}
