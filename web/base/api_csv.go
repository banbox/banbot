package base

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

type csvRow struct {
	timeMS int64
	values map[string]float64
}

// RegApiCsvAt registers CSV endpoints against one explicit runtime data root.
// The upload writes into the data directory: uploadGuards run ahead of it, on top of whatever guards api carries.
func RegApiCsvAt(api fiber.Router, dataDir string, opts op.FiberOptions, uploadGuards ...fiber.Handler) {
	h := csvHandlers{dataDir: dataDir}
	// the upload is a multipart form, which the JSON operation adapter cannot decode
	api.Post("/csv/upload", append(uploadGuards, h.postCsvUpload)...)
	op.Fiber(api, opts, h.csvOps()...)
}

func (h csvHandlers) csvOps() []op.Op {
	return []op.Op{
		op.Operation[csvHandlers, struct{}, csvListOut]{
			Meta:   op.Meta{Name: "list_csv_files", Path: "/csv/list", Level: op.Read, Idempotent: true, NoMCP: true, Summary: "List the CSV indicator files of the data directory"},
			Handle: func(_ context.Context, h csvHandlers, _ struct{}) (csvListOut, error) { return h.csvList() },
		}.Bind(h),
		op.Operation[csvHandlers, CsvDataArgs, csvDataOut]{
			Meta: op.Meta{Name: "read_csv_data", Method: "POST", Path: "/csv/data", Level: op.Read, Idempotent: true, NoMCP: true,
				Summary: "Read a CSV indicator file normalised to a K-line timeframe"},
			Handle: func(_ context.Context, h csvHandlers, in CsvDataArgs) (csvDataOut, error) { return h.csvData(in) },
		}.Bind(h),
	}
}

type csvHandlers struct{ dataDir string }

func (h csvHandlers) csvDir() string {
	return filepath.Join(h.dataDir, "csv")
}

func csvFilePath(dir, name string) (string, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || strings.ContainsAny(name, `/\`) {
		return "", &fiber.Error{Code: fiber.StatusBadRequest, Message: "invalid csv file name"}
	}
	if !strings.HasSuffix(strings.ToLower(name), ".csv") {
		return "", &fiber.Error{Code: fiber.StatusBadRequest, Message: "only .csv files are allowed"}
	}
	return filepath.Join(dir, name), nil
}

/*
postCsvUpload 上传CSV文件到BanDataDir/csv/
*/
func (h csvHandlers) postCsvUpload(c *fiber.Ctx) error {
	file, err := c.FormFile("file")
	if err != nil {
		return &fiber.Error{Code: fiber.StatusBadRequest, Message: "file is required"}
	}
	// multipart normalizes Filename with filepath.Base, which would otherwise
	// hide an unsafe original path on Windows before our boundary validation.
	_, disposition, err := mime.ParseMediaType(file.Header.Get("Content-Disposition"))
	if err != nil || disposition["filename"] != file.Filename {
		return &fiber.Error{Code: fiber.StatusBadRequest, Message: "invalid csv file name"}
	}
	csvDir := h.csvDir()
	dstPath, err := csvFilePath(csvDir, file.Filename)
	if err != nil {
		return err
	}
	if err := fsx.EnsureDir(csvDir, 0755); err != nil {
		return err
	}

	if err := c.SaveFile(file, dstPath); err != nil {
		return err
	}

	return c.JSON(fiber.Map{
		"code": 200,
		"msg":  "upload success",
		"name": file.Filename,
	})
}

type csvListOut struct {
	Code int                      `json:"code"`
	Data []map[string]interface{} `json:"data"`
}

type csvDataOut struct {
	Code    int                  `json:"code"`
	Data    []map[string]float64 `json:"data"`
	Columns []string             `json:"columns"`
	Summary map[string]any       `json:"summary"`
}

/*
csvList 获取CSV云端指标列表
扫描BanDataDir/csv/目录下的所有csv文件
*/
func (h csvHandlers) csvList() (csvListOut, error) {
	csvDir := h.csvDir()
	if err := fsx.EnsureDir(csvDir, 0755); err != nil {
		return csvListOut{}, err
	}

	entries, err := os.ReadDir(csvDir)
	if err != nil {
		return csvListOut{}, err
	}

	result := make([]map[string]interface{}, 0)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(strings.ToLower(name), ".csv") {
			continue
		}
		result = append(result, map[string]interface{}{
			"name":    name,
			"title":   name,
			"is_main": false,
			"cloud":   true,
		})
	}

	return csvListOut{Code: 200, Data: result}, nil
}

const (
	maxCsvBars   = 500_000
	maxCsvTFSecs = 366 * 24 * 3600
)

type CsvDataArgs struct {
	Name      string   `json:"name" validate:"required"`
	StartMS   int64    `json:"start_ms" validate:"required"`
	EndMS     int64    `json:"end_ms" validate:"required"`
	TFSecs    int      `json:"tf_secs" validate:"required"`
	TimeCol   string   `json:"time_col"`
	ValueCols []string `json:"value_cols"`
}

/*
csvData 获取CSV数据，按kline时间范围和周期进行标准化
*/
func (h csvHandlers) csvData(args CsvDataArgs) (csvDataOut, error) {
	csvPath, err := csvFilePath(h.csvDir(), args.Name)
	if err != nil {
		return csvDataOut{}, err
	}
	// one row is allocated per period of the range, so both ends of the request bound the memory used
	klineTFMS := int64(args.TFSecs) * 1000
	if args.TFSecs <= 0 || args.TFSecs > maxCsvTFSecs || args.EndMS <= args.StartMS || uint64(args.EndMS-args.StartMS)/uint64(klineTFMS) > maxCsvBars {
		return csvDataOut{}, op.Invalid("range", fmt.Sprintf("provide tf_secs and an end after start spanning at most %d periods", maxCsvBars))
	}
	if _, err := os.Stat(csvPath); os.IsNotExist(err) {
		return csvDataOut{}, &fiber.Error{Code: fiber.StatusNotFound, Message: "csv file not found: " + args.Name}
	}

	file, err := os.Open(csvPath)
	if err != nil {
		return csvDataOut{}, err
	}
	defer file.Close()

	reader := csv.NewReader(file)

	// 读取表头
	headers, err := reader.Read()
	if err != nil {
		return csvDataOut{}, &fiber.Error{Code: fiber.StatusBadRequest, Message: "failed to read csv headers"}
	}

	// 找到time列索引
	timeCol := args.TimeCol
	if timeCol == "" {
		timeCol = "time"
	}
	timeIdx := -1
	colIdxMap := make(map[string]int)
	for i, h := range headers {
		h = strings.TrimSpace(h)
		headers[i] = h
		colIdxMap[h] = i
		if strings.ToLower(h) == strings.ToLower(timeCol) {
			timeIdx = i
		}
	}
	if timeIdx < 0 {
		return csvDataOut{}, &fiber.Error{Code: fiber.StatusBadRequest, Message: "time column not found in csv"}
	}

	// 确定要读取的值列
	valueCols := args.ValueCols
	if len(valueCols) == 0 {
		// 默认读取除time外的所有列
		for _, h := range headers {
			if h != timeCol {
				valueCols = append(valueCols, h)
			}
		}
	}

	// 读取所有数据，先不过滤时间范围以获取文件概况
	var allRows []csvRow

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}

		// 解析时间
		timeVal, err := btime.ParseTimeMS(record[timeIdx])
		if err != nil {
			continue
		}

		// 读取值列
		values := make(map[string]float64)
		for _, col := range valueCols {
			if idx, ok := colIdxMap[col]; ok && idx < len(record) {
				if v, err := strconv.ParseFloat(strings.TrimSpace(record[idx]), 64); err == nil {
					values[col] = v
				}
			}
		}

		allRows = append(allRows, csvRow{timeMS: timeVal, values: values})
	}

	// 构建文件概况
	fileSummary := map[string]interface{}{
		"total_rows": len(allRows),
	}

	if len(allRows) > 0 {
		// 按时间排序以获取准确的起止时间
		sort.Slice(allRows, func(i, j int) bool {
			return allRows[i].timeMS < allRows[j].timeMS
		})
		fileSummary["start_ms"] = allRows[0].timeMS
		fileSummary["end_ms"] = allRows[len(allRows)-1].timeMS
		if len(allRows) > 1 {
			fileSummary["detected_tf_ms"] = detectTimeFrame(allRows)
		}
	}

	// 过滤时间范围
	var rows []csvRow
	for _, row := range allRows {
		if row.timeMS >= args.StartMS && row.timeMS <= args.EndMS {
			rows = append(rows, row)
		}
	}

	fileSummary["filtered_rows"] = len(rows)
	fileSummary["request_start_ms"] = args.StartMS
	fileSummary["request_end_ms"] = args.EndMS

	if len(rows) == 0 {
		return csvDataOut{Code: 200, Data: []map[string]float64{}, Columns: valueCols, Summary: fileSummary}, nil
	}

	// 按时间排序
	sort.Slice(rows, func(i, j int) bool {
		return rows[i].timeMS < rows[j].timeMS
	})

	// 计算CSV数据的时间周期
	csvTFMS := detectTimeFrame(rows)

	// 标准化数据到kline周期
	result := normalizeToKlineTF(rows, klineTFMS, csvTFMS, args.StartMS, args.EndMS, valueCols)

	return csvDataOut{Code: 200, Data: result, Columns: valueCols, Summary: fileSummary}, nil
}

// detectTimeFrame 检测CSV数据的时间周期（毫秒）
func detectTimeFrame(rows []csvRow) int64 {
	if len(rows) < 2 {
		return 60000 // 默认1分钟
	}

	// 统计相邻时间差
	diffs := make(map[int64]int)
	for i := 1; i < len(rows) && i < 100; i++ {
		diff := rows[i].timeMS - rows[i-1].timeMS
		if diff > 0 {
			diffs[diff]++
		}
	}

	// 找到最常见的时间差
	maxCount := 0
	var mostCommon int64 = 60000
	for diff, count := range diffs {
		if count > maxCount {
			maxCount = count
			mostCommon = diff
		}
	}

	return mostCommon
}

// normalizeToKlineTF 将CSV数据标准化到kline的时间周期
// 返回数组长度严格匹配: (endMS - startMS) / 1000 / tfSecs
func normalizeToKlineTF(rows []csvRow, klineTFMS, csvTFMS, startMS, endMS int64, valueCols []string) []map[string]float64 {
	// 计算期望的输出数量
	count := int((endMS - startMS) / klineTFMS)
	result := make([]map[string]float64, count)

	// 初始化所有位置为空map
	for i := range result {
		result[i] = make(map[string]float64)
	}

	if len(rows) == 0 {
		return result
	}

	// 构建时间到数据的映射，按kline周期对齐
	// 对于CSV周期<=kline周期：采样，取每个kline周期内最后一个值
	barData := make(map[int64]map[string]float64)
	for _, row := range rows {
		barTime := alignTime(row.timeMS, klineTFMS)
		// 每个barTime保留最后一个值（采样）
		barData[barTime] = row.values
	}

	// 填充结果数组
	var prevValues map[string]float64
	for i := 0; i < count; i++ {
		t := startMS + int64(i)*klineTFMS
		if data, ok := barData[t]; ok {
			// 有数据，复制到结果
			for k, v := range data {
				result[i][k] = v
			}
			prevValues = data
		} else if csvTFMS > klineTFMS && prevValues != nil {
			// CSV周期更大（数据更稀疏），用前一个值填充
			for k, v := range prevValues {
				result[i][k] = v
			}
		}
		// 其他情况保持空map（前面缺失、CSV周期更小时的中间缺失）
	}

	return result
}

// alignTime 将时间对齐到指定周期
func alignTime(timeMS, tfMS int64) int64 {
	return (timeMS / tfMS) * tfMS
}
