package tools

import (
	"archive/zip"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// collectGoFiles 递归收集指定目录及其子目录下所有的.go文件
func collectGoFiles(rootPath string) ([]string, error) {
	var goFiles []string
	err := filepath.Walk(rootPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		// 跳过目录，只处理文件
		if !info.IsDir() && strings.HasSuffix(strings.ToLower(info.Name()), ".go") {
			goFiles = append(goFiles, path)
		}
		return nil
	})
	return goFiles, err
}

// ZipBacktestResult 压缩回测结果为zip数据
// maxFileSize: 最大允许的文件大小(字节)，超过此大小的文件不添加到zip中，0表示不限制
func ZipBacktestResult(resultPath string, cleanIfSuccess, withOrders bool, maxFileSize int64) ([]byte, error) {
	return zipBacktestResult(resultPath, cleanIfSuccess, withOrders, maxFileSize, false, 0)
}

// ZipBacktestResultStrict is ZipBacktestResult for shipping a finished run to the site: detail.json is the result, so it
// is never skipped. It must exist, is limited by maxDetailSize (0 = unlimited) instead of maxFileSize, and any failure to
// read or add it is an error that leaves resultPath untouched (the other files are still skipped by maxFileSize as before).
func ZipBacktestResultStrict(resultPath string, cleanIfSuccess, withOrders bool, maxFileSize, maxDetailSize int64) ([]byte, error) {
	return zipBacktestResult(resultPath, cleanIfSuccess, withOrders, maxFileSize, true, maxDetailSize)
}

func zipBacktestResult(resultPath string, cleanIfSuccess, withOrders bool, maxFileSize int64, strictDetail bool, maxDetailSize int64) ([]byte, error) {
	if !fsx.Exists(resultPath) {
		return nil, fmt.Errorf("backtest result not exist: %s", resultPath)
	}

	names := []string{"detail.json", "config.yml", "out.log"}
	if withOrders {
		names = append(names, "orders.gob")
	}
	var fileList []string
	for _, name := range names {
		fileList = append(fileList, filepath.Join(resultPath, name))
	}
	// 递归收集所有.go文件
	goFiles, err := collectGoFiles(resultPath)
	if err != nil {
		log.Warn("Failed to find go files", zap.Error(err))
	} else {
		for _, goFile := range goFiles {
			fileList = append(fileList, goFile)
		}
	}

	var buf bytes.Buffer
	zipWriter := zip.NewWriter(&buf)
	successCount := 0
	for _, filePath := range fileList {
		// 计算相对于resultPath的相对路径
		fileName, err := filepath.Rel(resultPath, filePath)
		if err != nil {
			// 如果无法计算相对路径，使用文件名
			fileName = filepath.Base(filePath)
		}

		isDetail := strictDetail && fileName == "detail.json"
		// 跳过不存在的文件
		if !fsx.Exists(filePath) {
			if isDetail {
				return nil, fmt.Errorf("backtest result file detail.json is missing in %s", resultPath)
			}
			log.Debug("File not found, skipping", zap.String("file", fileName))
			continue
		}

		// 检查文件大小
		if isDetail {
			fileInfo, err := os.Stat(filePath)
			if err != nil {
				return nil, fmt.Errorf("stat detail.json: %w", err)
			}
			if maxDetailSize > 0 && fileInfo.Size() > maxDetailSize {
				return nil, fmt.Errorf("detail.json is %d bytes, over the %d byte limit of a shipped result", fileInfo.Size(), maxDetailSize)
			}
		} else if maxFileSize > 0 {
			fileInfo, err := os.Stat(filePath)
			if err != nil {
				log.Warn("Failed to stat file", zap.String("file", fileName), zap.Error(err))
				continue
			}
			if fileInfo.Size() > maxFileSize {
				log.Warn("File too large, skipping", zap.String("file", fileName),
					zap.Int64("size", fileInfo.Size()), zap.Int64("maxSize", maxFileSize))
				continue
			}
		}

		// 读取文件内容
		fileData, err := os.ReadFile(filePath)
		if err != nil {
			if isDetail {
				return nil, fmt.Errorf("read detail.json: %w", err)
			}
			log.Warn("Failed to read file", zap.String("file", fileName), zap.Error(err))
			continue
		}

		// 创建ZIP文件中的条目
		zipPath := strings.ReplaceAll(fileName, "\\", "/")

		w, err := zipWriter.Create(zipPath)
		if err != nil {
			if isDetail {
				return nil, fmt.Errorf("zip detail.json: %w", err)
			}
			log.Warn("Failed to create zip entry", zap.String("file", fileName), zap.Error(err))
			continue
		}

		// 写入文件内容
		if _, err = w.Write(fileData); err != nil {
			if isDetail {
				return nil, fmt.Errorf("zip detail.json: %w", err)
			}
			log.Warn("Failed to write to zip", zap.String("file", fileName), zap.Error(err))
			continue
		}
		successCount += 1
	}

	if successCount == 0 {
		return nil, fmt.Errorf("no valid backtest files to upload")
	}

	// 关闭ZIP writer
	if err = zipWriter.Close(); err != nil {
		return nil, fmt.Errorf("failed to close zip writer: %w", err)
	}

	if cleanIfSuccess {
		if err = os.RemoveAll(resultPath); err != nil {
			log.Warn("Failed to delete local backtest files", zap.String("path", resultPath), zap.Error(err))
		}
	}
	return buf.Bytes(), nil
}
