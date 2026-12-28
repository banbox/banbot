// Package datadir seeds a new data directory with the default configuration and message catalogs.
package datadir

import (
	"bytes"
	"embed"
	"fmt"
	"os"
	"path"
	"path/filepath"

	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

//go:embed config.yml
var configData []byte

//go:embed config.local.yml
var configLocalData []byte

//go:embed zh-CN/*
var zhCNData embed.FS

//go:embed en-US/*
var enUSData embed.FS

// ConfigTemplate is the default config.yml written into a new data directory.
func ConfigTemplate() []byte { return configData }

// Sample is the strategy a new config.local.yml starts with.
type Sample struct {
	Name, Timeframe, Params string
}

// samples are tried in order: the strategy of the project template, then the built-in example.
var samples = []Sample{
	{Name: "ma:demo", Timeframe: "8h", Params: "{atr: 15}"},
	{Name: "examples:ma_cross", Timeframe: "1h", Params: "{fast: 5, slow: 20}"},
}

// PickSample returns the first sample strategy registered reports, or false when the binary has none of them.
func PickSample(registered func(name string) bool) (Sample, bool) {
	for _, s := range samples {
		if registered(s.Name) {
			return s, true
		}
	}
	return Sample{}, false
}

const emptyRunPolicy = "run_policy: []\n"

// LoginUser is the dashboard login `bot init` writes.
const LoginUser = "ban"

func localConfig(sample *Sample, passwordHash string) []byte {
	block := "# No sample strategy is registered in this binary: add yours (`bot list-strats` lists them).\n" + emptyRunPolicy
	if sample != nil {
		block = fmt.Sprintf("run_policy:\n  - name: %s\n    run_timeframes: [%s]\n    # pairs: [BTC]\n    params: %s\n",
			sample.Name, sample.Timeframe, sample.Params)
	}
	if passwordHash != "" {
		block += fmt.Sprintf("# Dashboard login. `bot init` showed the password once; only its bcrypt hash is kept here.\n"+
			"api_server:\n  users:\n    - user: %s\n      pwd_hash: '%s'\n      allow_ips: []\n      acc_roles: {default: admin, user1: admin}\n",
			LoginUser, passwordHash)
	}
	return bytes.Replace(configLocalData, []byte(emptyRunPolicy), []byte(block), 1)
}

// InitDataDirAt creates the developer data layout at an explicit directory with no sample strategy and no login.
func InitDataDirAt(dataDir string) *errs.Error { return InitDataDirWith(dataDir, nil, "") }

// InitDataDirWith is InitDataDirAt writing sample and the login of passwordHash (bcrypt) into a new config.local.yml.
func InitDataDirWith(dataDir string, sample *Sample, passwordHash string) *errs.Error {
	if dataDir == "" {
		return errs.NewMsg(errs.CodeParamRequired, "-datadir or env `BanDataDir` is required")
	}
	err_ := fsx.EnsureDir(dataDir, 0755)
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	configPath := filepath.Join(dataDir, "config.yml")
	configLocalPath := filepath.Join(dataDir, "config.local.yml")
	if !fsx.Exists(configPath) && !fsx.Exists(configLocalPath) {
		// dont init config in dataDir if any of config.yml/config.local.yml exist
		err := fsx.WriteFile(configPath, configData)
		if err != nil {
			return err
		}
		log.Info("init done", zap.String("p", configPath))
		err = fsx.WriteFile(configLocalPath, localConfig(sample, passwordHash))
		log.Info("init done", zap.String("p", configLocalPath))
		if err != nil {
			return err
		}
	}

	// 初始化语言文件
	for _, lang := range []string{"zh-CN", "en-US"} {
		err := initLangFile(dataDir, lang)
		if err != nil {
			return err
		}
	}

	return nil
}

func initLangFile(dataDir, lang string) *errs.Error {
	langDir := filepath.Join(dataDir, lang)
	err_ := fsx.EnsureDir(langDir, 0755)
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}

	// 获取对应的嵌入文件系统
	var embedFS embed.FS
	if lang == "zh-CN" {
		embedFS = zhCNData
	} else if lang == "en-US" {
		embedFS = enUSData
	} else {
		return nil // 不支持的语言，跳过
	}

	// 读取嵌入文件系统中的所有文件
	entries, err_ := embedFS.ReadDir(lang)
	if err_ != nil {
		return errs.New(errs.CodeRunTime, err_)
	}

	// 遍历所有文件
	for _, entry := range entries {
		if entry.IsDir() {
			continue // 跳过目录
		}

		fileName := entry.Name()
		sourcePath := path.Join(lang, fileName)
		targetPath := filepath.Join(langDir, fileName)

		// 从嵌入文件系统读取文件内容
		sourceData, err_ := embedFS.ReadFile(sourcePath)
		if err_ != nil {
			log.Warn("failed to read embedded file", zap.String("file", sourcePath), zap.Error(err_))
			continue
		}

		// 对于 messages.json 文件，进行合并更新
		if fileName == "messages.json" {
			if err := syncMessagesFile(targetPath, sourceData); err != nil {
				return err
			}
			continue
		}
		err := fsx.WriteFile(targetPath, sourceData)
		if err != nil {
			return err
		}
	}

	return nil
}

// syncMessagesFile merges embedded messages into an existing user file. The
// embedded copy is written only when the user file does not exist; an existing
// file that cannot be read or parsed is kept untouched so user edits are never
// overwritten by a failed merge.
func syncMessagesFile(targetPath string, sourceData []byte) *errs.Error {
	if _, statErr := os.Stat(targetPath); statErr != nil {
		if os.IsNotExist(statErr) {
			return fsx.WriteFile(targetPath, sourceData)
		}
		log.Warn("stat messages file fail, keep it", zap.String("file", targetPath), zap.Error(statErr))
		return nil
	}
	if err := mergeMessagesFile(targetPath, sourceData); err != nil {
		log.Warn("merge messages file fail, keep user file", zap.String("file", targetPath), zap.Error(err))
	}
	return nil
}

// mergeMessagesFile 合并更新 messages.json 文件
func mergeMessagesFile(targetPath string, sourceData []byte) *errs.Error {
	// 读取目标文件
	targetData, err_ := os.ReadFile(targetPath)
	if err_ != nil {
		return errs.New(errs.CodeIOReadFail, err_)
	}

	var sourceMap, targetMap map[string]string
	if err := utils2.UnmarshalString(string(sourceData), &sourceMap, utils2.JsonNumDefault); err != nil {
		return errs.New(errs.CodeUnmarshalFail, err)
	}
	if err := utils2.UnmarshalString(string(targetData), &targetMap, utils2.JsonNumDefault); err != nil {
		return errs.New(errs.CodeUnmarshalFail, err)
	}

	updated := false
	for key, value := range sourceMap {
		if _, exists := targetMap[key]; !exists {
			targetMap[key] = value
			updated = true
		}
	}

	if updated {
		newData, err_ := utils2.MarshalString(targetMap)
		if err_ != nil {
			return errs.New(errs.CodeMarshalFail, err_)
		}
		err := fsx.WriteFile(targetPath, []byte(newData))
		if err != nil {
			return err
		}
		log.Info("updated messages file", zap.String("file", targetPath))
	}

	return nil
}
