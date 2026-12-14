package config

import (
	"os"
	"path/filepath"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg/errs"
)

// UpdateLocal merges extra configs into <dataDir>/config.local.yml; dataDir is the resolved data directory of the run.
func UpdateLocal(dataDir string, configPaths []string, configData string, noDefault bool) *errs.Error {
	if dataDir == "" {
		return errs.NewMsg(core.ErrBadConfig, "data directory is required")
	}
	// 对于docker中启动，且传入了额外yml配置的，合并写入到config.local.yml，方便WebUI启动回测时保留额外的yml配置
	items := make([]string, 0, len(configPaths)+1)
	localCfgPath := filepath.Join(dataDir, "config.local.yml")
	expected, readErr := os.ReadFile(localCfgPath)
	if readErr != nil && !os.IsNotExist(readErr) {
		return errs.New(errs.CodeIOReadFail, readErr)
	}
	if _, err := os.Stat(localCfgPath); err == nil && !noDefault {
		items = append(items, localCfgPath)
	}
	rawNum := len(items)
	if configData != "" {
		tmpFile, err := os.CreateTemp("", "config_data_*.yml")
		if err != nil {
			return errs.New(errs.CodeIOReadFail, err)
		}
		tmpPath := tmpFile.Name()
		items = append(items, tmpPath)

		// Write ConfigData to temporary file
		if _, err = tmpFile.WriteString(configData); err != nil {
			tmpFile.Close()
			os.Remove(tmpPath)
			return errs.New(errs.CodeIOWriteFail, err)
		}
		tmpFile.Close()
		defer os.Remove(tmpPath)
	}
	if len(configPaths) > 0 {
		for _, item := range configPaths {
			items = append(items, NewSpecWithDirs(nil, dataDir, "").ParsePath(item))
		}
	}
	if len(items) == rawNum {
		return nil
	}
	content, err := MergeConfigPaths(items)
	if err != nil {
		return errs.New(errs.CodeIOReadFail, err)
	}
	if _, err := ParseSpec([]byte(content), localCfgPath, EnvExpandAll()); err != nil {
		return err
	}
	return WriteConfigAtomic(localCfgPath, expected, []byte(content))
}

func MergeConfigPaths(paths []string, skips ...string) (string, error) {
	var content string
	var err error
	if len(paths) > 1 {
		content, err = fsx.MergeYamlStr(paths, skips...)
		if err != nil {
			return "", err
		}
	} else if len(paths) == 1 {
		var data []byte
		data, err = os.ReadFile(paths[0])
		if err != nil {
			return "", err
		}
		content = string(data)
	}
	return content, nil
}
