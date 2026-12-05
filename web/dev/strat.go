package dev

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	reStratName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]+$`)
	errNoInit   = errors.New("no init found")
	errBadRoot  = errors.New("invalid strategy root dir, go.mod & main.go must be included")
)

func (s *DevServer) getRootDir() (string, error) {
	stratDir := s.StrategyDir()
	if stratDir != "" {
		return stratDir, nil
	}

	// 获取工作目录
	workDir, err := os.Getwd()
	if workDir == "" || err != nil {
		// 获取可执行文件路径
		execPath, err := os.Executable()
		if err != nil {
			return "", fmt.Errorf("get strategy root dir fail: %v", err)
		}
		workDir = filepath.Dir(execPath)
	}

	// 检查 go.mod main.go 文件是否存在
	_, err = os.Stat(filepath.Join(workDir, "go.mod"))
	if err != nil && os.IsNotExist(err) {
		return "", errBadRoot
	}
	_, err = os.Stat(filepath.Join(workDir, "main.go"))
	if err != nil && os.IsNotExist(err) {
		return "", errBadRoot
	}
	return workDir, nil
}

const agentScaffoldGuide = "# Banbot strategy project\n\n" +
	"Build the strategy binary from the project root and verify the local research MCP setup:\n\n" +
	"```sh\n" +
	"go build -o bot .\n" +
	"export BanDataDir=\"/path/to/research-data\"\n" +
	"./bot mcp doctor --project-dir . --datadir \"$BanDataDir\"\n" +
	"```\n\n" +
	"Use `.mcp.json.example` as a read-only stdio configuration. Replace its placeholders " +
	"with absolute paths to the built binary, this project, and a local research data directory. " +
	"Keep credentials out of client configuration, source files, and research reports.\n\n" +
	"Report task IDs, sample ranges, costs, data gaps, and permission limits when summarizing research.\n"

const agentScaffoldMCP = `{
  "mcpServers": {
    "banbot-research": {
      "command": "/path/to/strategy-project/bot",
      "args": ["mcp", "--read-only", "--project-dir", "/path/to/strategy-project", "--datadir", "/path/to/research-data"]
    }
  }
}
`

// WriteAgentScaffold adds the missing agent files to an existing strategy project.
func WriteAgentScaffold(projectDir string) error {
	info, err := os.Lstat(projectDir)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("%w: expected a project directory without a symlink", errBadRoot)
	}
	root, err := os.OpenRoot(projectDir)
	if err != nil {
		return err
	}
	defer root.Close()
	opened, err := root.Stat(".")
	current, pathErr := os.Lstat(projectDir)
	if err != nil || pathErr != nil || !os.SameFile(info, opened) || !os.SameFile(info, current) {
		return fmt.Errorf("%w: project directory changed", errBadRoot)
	}
	return writeAgentScaffold(root)
}

func writeAgentScaffold(root *os.Root) error {
	for _, name := range []string{"go.mod", "main.go"} {
		info, err := root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() {
			return fmt.Errorf("%w: expected regular file %s", errBadRoot, name)
		}
	}
	files := []struct{ name, contents string }{
		{"AGENTS.md", agentScaffoldGuide},
		{".mcp.json.example", agentScaffoldMCP},
	}
	for _, file := range files {
		if err := checkScaffoldFile(root, file.name); err != nil {
			return err
		}
	}
	for _, file := range files {
		err := writeNewProjectFile(root, file.name, file.contents)
		if errors.Is(err, os.ErrExist) {
			err = checkScaffoldFile(root, file.name)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func checkScaffoldFile(root *os.Root, name string) error {
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: expected regular file %s", errBadRoot, name)
	}
	return nil
}

func writeNewProjectFile(root *os.Root, name, contents string) error {
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	_, writeErr := io.WriteString(file, contents)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return errors.Join(err, root.Remove(name))
	}
	return nil
}

func (s *DevServer) makeNewStrat(folder, name string, agentScaffold bool) error {
	// 验证策略名称格式
	if !reStratName.MatchString(name) || !token.IsIdentifier(name) || name == "init" {
		return fmt.Errorf("invalid strategy name format")
	}
	if !filepath.IsLocal(folder) || strings.Contains(folder, `\`) || slices.Contains(strings.Split(folder, "/"), "..") {
		return fmt.Errorf("invalid strategy folder: %s", folder)
	}
	folder = filepath.Clean(folder)
	pkgName := filepath.Base(folder)
	if !token.IsIdentifier(pkgName) || pkgName == "_" {
		return fmt.Errorf("invalid strategy package name: %s", pkgName)
	}

	s.fileOpMu.Lock()
	defer s.fileOpMu.Unlock()
	if err := s.checkNewStrategyPaths(folder); err != nil {
		return err
	}
	baseDir, err := s.getRootDir()
	if err != nil {
		return err
	}

	root, err := os.OpenRoot(baseDir)
	if err != nil {
		return err
	}
	defer root.Close()

	stratDir, err := root.OpenRoot(folder)
	if err != nil {
		return fmt.Errorf("open strategy folder %s: %w", folder, err)
	}
	defer stratDir.Close()

	filename := name + ".go"
	if _, err := stratDir.Lstat(filename); err == nil {
		return fmt.Errorf("strategy file already exists: %s", name)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if agentScaffold {
		if err := writeAgentScaffold(root); err != nil {
			return err
		}
	}

	content := fmt.Sprintf(`package %s

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

func %s(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		WarmupNum:   100,
		OnBar: func(s *strat.StratJob) {
		},
	}
}
`, pkgName, name)

	if err := writeNewProjectFile(stratDir, filename, content); err != nil {
		return err
	}

	if err := registerStrategyInInit(stratDir, pkgName, name); err != nil {
		return err
	}

	return ensurePkgPack(root, folder)
}

func registerStrategyInInit(root *os.Root, pkgName, stratName string) error {
	files, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}

	// 优先处理 main.go
	const mainGoPath = "main.go"
	err = regGoInit(root, mainGoPath, pkgName, stratName)
	mainExists := errors.Is(err, errNoInit)
	if err == nil {
		return nil
	} else if !errors.Is(err, errNoInit) && !os.IsNotExist(err) {
		return err
	}

	// 如果 main.go 不存在或处理失败，遍历其他 .go 文件
	for _, file := range files {
		if !file.IsDir() && strings.HasSuffix(file.Name(), ".go") && file.Name() != "main.go" {
			err = regGoInit(root, file.Name(), pkgName, stratName)
			if err == nil {
				return nil
			} else if !errors.Is(err, errNoInit) && !os.IsNotExist(err) {
				return err
			}
		}
	}

	// 如果没有找到合适的文件，创建或更新 main.go
	initBody := fmt.Sprintf(`
func init() {
	strat.AddStratGroup("%s", map[string]strat.FuncMakeStrat{
		"%s": %s,
	})
}

`, pkgName, stratName, stratName)
	if !mainExists {
		content := fmt.Sprintf(`package %s

import "github.com/banbox/banbot/strat"
%v`, pkgName, initBody)
		return writeNewProjectFile(root, mainGoPath, content)
	}

	// 在 main.go 中添加 init 函数
	content, err := root.ReadFile(mainGoPath)
	if err != nil {
		return err
	}
	text := strings.TrimSpace(string(content))
	if !strings.HasPrefix(text, "package") {
		text = fmt.Sprintf("package %s\n\n%s", pkgName, text)
	}

	// 检查是否需要添加 strat 包导入
	if !strings.Contains(text, "github.com/banbox/banbot/strat") {
		lines := strings.Split(text, "\n")
		var newLines []string
		importAdded := false
		for i, line := range lines {
			newLines = append(newLines, line)
			if i == 1 {
				newLines = append(newLines, "import \"github.com/banbox/banbot/strat\"")
				importAdded = true
			}
		}
		if !importAdded {
			newLines = append([]string{lines[0], "", "import \"github.com/banbox/banbot/strat\""}, lines[1:]...)
		}
		text = strings.Join(newLines, "\n")
	}

	// 在第一个 func 前添加 init 函数
	if idx := strings.Index(text, "func "); idx != -1 {
		text = text[:idx] + initBody + text[idx:]
	} else {
		text += initBody
	}

	return root.WriteFile(mainGoPath, []byte(text), 0644)
}

func regGoInit(root *os.Root, filePath, baseName, stratName string) error {
	file, err := root.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	var lines []string
	var initFound bool
	var inInit bool
	var mapFound bool

	for scanner.Scan() {
		line := scanner.Text()
		if !initFound && strings.Contains(line, "func init() {") {
			initFound = true
			inInit = true
		} else if inInit {
			if strings.HasPrefix(line, "}") {
				if !mapFound {
					lines = append(lines, fmt.Sprintf(`
	strat.AddStratGroup("%s", map[string]strat.FuncMakeStrat{
		"%s": %s,
	})
`, baseName, stratName, stratName))
				}
				inInit = false
			} else {
				if strings.Contains(line, "map[string]strat.FuncMakeStrat{") {
					mapFound = true
				} else if mapFound {
					indentation := regexp.MustCompile(`^\s*`).FindString(line)
					lines = append(lines, fmt.Sprintf("%s\"%s\": %s,", indentation, stratName, stratName))
					inInit = false
				}
			}
		}
		lines = append(lines, line)
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if !initFound {
		return errNoInit
	}

	return root.WriteFile(filePath, []byte(strings.Join(lines, "\n")), 0644)
}

func ensurePkgPack(root *os.Root, stratDir string) error {
	// 读取 go.mod 文件
	modContent, err := root.ReadFile("go.mod")
	if err != nil {
		return fmt.Errorf("failed to read go.mod: %v", err)
	}

	// 查找模块名
	scanner := bufio.NewScanner(bytes.NewReader(modContent))
	var appPkg string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "module ") {
			appPkg = strings.TrimSpace(strings.TrimPrefix(line, "module "))
			break
		}
	}
	if appPkg == "" {
		return fmt.Errorf("module declaration not found in go.mod")
	}

	// 构建完整的包路径
	pkgPath := appPkg + "/" + filepath.ToSlash(stratDir)

	// 读取 main.go
	const mainPath = "main.go"
	mainContent, err := root.ReadFile(mainPath)
	if err != nil {
		return fmt.Errorf("failed to read main.go: %v", err)
	}

	lines := strings.Split(string(mainContent), "\n")
	var newLines []string
	inImport := false
	found := false
	lastImportLine := -1
	quotePkg := strconv.Quote(pkgPath)

	for i, line := range lines {
		if strings.HasPrefix(line, "import (") {
			inImport = true
		} else if inImport {
			if strings.HasPrefix(line, ")") {
				inImport = false
				lastImportLine = i
			} else if strings.Contains(line, quotePkg) {
				found = true
			}
		}
		newLines = append(newLines, line)
	}

	if !found && lastImportLine > 0 {
		// 在 import 块的末尾添加新的导入
		importLine := fmt.Sprintf("\t_ %s", quotePkg)
		newLines = append(newLines[:lastImportLine], append([]string{importLine}, newLines[lastImportLine:]...)...)
	}

	return root.WriteFile(mainPath, []byte(strings.Join(newLines, "\n")), 0644)
}
