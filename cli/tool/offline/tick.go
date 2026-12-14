package offline

import (
	"archive/zip"
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// TickWorker owns one tick conversion invocation. Its candle buffer and
// range filters must not be shared across concurrent commands.
type TickWorker struct {
	ConcurNum int
	TimeMSMin int64
	TimeMSMax int64
	symKLines map[string][]*banexg.Kline
	klineLock sync.Mutex
}

func NewTickWorker(concurNum int) *TickWorker {
	if concurNum < 1 {
		concurNum = 5
	}
	return &TickWorker{ConcurNum: concurNum, symKLines: make(map[string][]*banexg.Kline)}
}

type FuncConvert func(inPath string, file *zip.File, writer *zip.Writer) *errs.Error

type FuncTickBar func(inPath string, row []string) (string, int64, [5]float64)

func zipConvert(inPath, outPath, suffix string, convert FuncConvert, pBar *cliui.PrgBar) *errs.Error {
	r, err := zip.OpenReader(inPath)
	if err != nil {
		pBar.Add(core.StepTotal)
		return errs.New(errs.CodeIOReadFail, err)
	}
	defer r.Close()
	if err = fsx.EnsureDir(filepath.Dir(outPath), 0755); err != nil {
		pBar.Add(core.StepTotal)
		return errs.New(errs.CodeIOWriteFail, err)
	}
	out, err := os.Create(outPath)
	if err != nil {
		pBar.Add(core.StepTotal)
		return errs.New(errs.CodeIOWriteFail, err)
	}
	defer out.Close()
	zipWriter := zip.NewWriter(out)
	defer zipWriter.Close()
	bar := pBar.NewJob(len(r.File))
	defer bar.Done()
	for _, f := range r.File {
		bar.Add(1)
		if f.FileInfo().IsDir() || !strings.HasSuffix(f.Name, suffix) {
			continue
		}
		err2 := convert(inPath, f, zipWriter)
		if err2 != nil {
			return err2
		}
	}
	return nil
}

func ConvertFiles(inPath, outPath, srcSuffix string, concurNum int, makeOutPath func(string, string) string, convert FuncConvert) *errs.Error {
	names, err := fsx.FindPathNames(inPath, ".zip")
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return errs.NewMsg(errs.CodeParamInvalid, "no zip file found in %s", inPath)
	}
	var dirPath = names[0]
	names = names[1:]
	pBar := cliui.NewPrgBar(len(names)*core.StepTotal, "")
	defer pBar.Close()
	return colls.ParallelRun(names, concurNum, func(_ int, name string) *errs.Error {
		fileOutPath := makeOutPath(outPath, name)
		_, err_ := os.Stat(fileOutPath)
		if err_ == nil {
			// 已存在，跳过
			pBar.Add(core.StepTotal)
			return nil
		}
		fileInPath := filepath.Join(dirPath, name)
		return zipConvert(fileInPath, fileOutPath, srcSuffix, convert, pBar)
	})
}

func IsRawContract(name string) bool {
	if strings.Contains(name, "&") {
		// 跳过价差数据
		return false
	}
	// 检查是否以价差前缀开始
	if name == "" {
		return false
	}
	if name[0] == 'S' || name[0] == 'I' {
		parts := strings.Split(name, " ")
		prefix := strings.ToUpper(parts[0])
		if prefix == "SPD" || prefix == "SPC" || prefix == "SP" || prefix == "IPS" {
			return false
		}
	}
	// 检查是否最后一个字母是数字
	parts := strings.Split(name, ".")
	cleanName := parts[0]
	if len(parts) > 1 {
		cleanName = parts[len(parts)-2]
	}
	if cleanName == "README" || strings.HasSuffix(cleanName, "efp") {
		// 跳过期货转现货efp
		return false
	}
	if strings.HasSuffix(cleanName, "TAS") {
		// 以结算价交易
		return true
	}
	if cleanName == "IMCI" {
		return true
	}
	lastChar := cleanName[len(cleanName)-1]
	if lastChar < '0' || lastChar > '9' {
		// 文件名不是以数字结尾的，不是合约数据，跳过
		log.Info("skip non tick", zap.String("name", name))
		return false
	}
	return true
}

// TickOptions name the input and output directories of the tick tools.
type TickOptions struct {
	In  string // input file or directory
	Out string // output file or directory
}

func RunFormatTick(opts TickOptions) *errs.Error {
	return RunFormatTickWithWorker(opts, NewTickWorker(5))
}

func RunFormatTickWithWorker(opts TickOptions, worker *TickWorker) *errs.Error {
	if worker == nil {
		return errs.NewMsg(errs.CodeParamRequired, "tick worker is required")
	}
	if opts.In == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--in is required")
	}
	if opts.Out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	layout := "20060102 15:04:05"
	loc, err_ := time.LoadLocation("Asia/Shanghai")
	if err_ != nil {
		return errs.New(errs.CodeRunTime, err_)
	}
	handleEntry := func(inPath string, file *zip.File, out *zip.Writer) *errs.Error {
		if !IsRawContract(file.Name) {
			return nil
		}
		fReader, err_ := file.Open()
		if err_ != nil {
			return errs.New(errs.CodeIOReadFail, err_)
		}
		rows, err_ := csv.NewReader(fReader).ReadAll()
		if err_ != nil {
			return errs.New(errs.CodeIOReadFail, err_)
		}
		items := make([][]string, 0)
		for _, row := range rows {
			if len(row) < 13 {
				log.Error("columns invalid", zap.Int("num", len(row)), zap.String("name", inPath))
				continue
			}
			if row[0] == "TradingDay" {
				continue
			}
			// TradingDay,InstrumentID,UpdateTime,UpdateMillisec,LastPrice,Volume,BidPrice1,BidVolume1,
			// AskPrice1,AskVolume1,AveragePrice,Turnover,OpenInterest
			// 24年之前15列，之后13列，最后两列是：UpperLimitPrice,LowerLimitPrice
			dateStr := row[0] + " " + row[2]
			timeObj, err_ := time.ParseInLocation(layout, dateStr, loc)
			if err_ != nil {
				return errs.New(errs.CodeRunTime, err_)
			}
			milliSecs, _ := strconv.ParseInt(row[3], 10, 64)
			timeMS := timeObj.UnixMilli() + milliSecs
			bidPrice1, _ := strconv.ParseFloat(row[6], 64)
			askPrice1, _ := strconv.ParseFloat(row[8], 64)
			avgPrice, _ := strconv.ParseFloat(row[10], 64)
			if bidPrice1 == 0 && askPrice1 == 0 && avgPrice == 0 {
				continue
			}
			// InstrumentID,Time,LastPrice,Volume,BidPrice1,BidVolume1,
			// AskPrice1,AskVolume1,AveragePrice,Turnover,OpenInterest,UpperLimitPrice,LowerLimitPrice
			item := append([]string{row[1], strconv.FormatInt(timeMS, 10)}, row[4:]...)
			items = append(items, item)
		}
		if len(items) == 0 {
			return nil
		}
		outWriter, err_ := out.Create(file.Name)
		if err_ != nil {
			return errs.New(errs.CodeIOWriteFail, err_)
		}
		csvWriter := csv.NewWriter(outWriter)
		err_ = csvWriter.WriteAll(items)
		if err_ != nil {
			return errs.New(errs.CodeIOWriteFail, err_)
		}
		csvWriter.Flush()
		return nil
	}
	makeOutPath := func(dirPath, name string) string {
		name = strings.ReplaceAll(name, "marketdatacsv", "")
		return filepath.Join(dirPath, name)
	}
	return ConvertFiles(opts.In, opts.Out, ".csv", worker.ConcurNum, makeOutPath, handleEntry)
}

func Build1mWithTicks(opts TickOptions) *errs.Error {
	return Build1mWithTicksWithWorker(opts, NewTickWorker(5))
}

func Build1mWithTicksWithWorker(opts TickOptions, worker *TickWorker) *errs.Error {
	if worker == nil {
		return errs.NewMsg(errs.CodeParamRequired, "tick worker is required")
	}
	if opts.In == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--in is required")
	}
	if opts.Out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	names, err := fsx.FindPathNames(opts.In, ".zip")
	if err != nil {
		return err
	}
	if err_ := fsx.EnsureDir(opts.Out, 0755); err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	if len(names) == 0 {
		return errs.NewMsg(errs.CodeParamInvalid, "no zip file found in %s", opts.In)
	}
	var dirPath = names[0]
	names = names[1:]
	if worker.TimeMSMin > 0 || worker.TimeMSMax > 0 {
		log.Info("enable time filter", zap.Int64("min", worker.TimeMSMin), zap.Int64("max", worker.TimeMSMax))
	}
	// Input: There is only a folder of years in the root directory, and a zip package for each trading day under each year folder, and the tick data of the day is stored in the contract name in each zip
	// Output: A ZIP archive in the root directory every year, and each zip stores 1M data of the contract in CSV with the contract name
	// 输入：根目录下只有年份的文件夹，每个年份文件夹下每个交易日一个zip压缩包，每个zip内以合约名称存储当日tick数据
	// 输出：根目录下每年一个zip压缩包，每个zip内以合约名称csv存储当年该合约的1m数据
	layout := "20060102 15:04:05"
	loc, err_ := time.LoadLocation("Asia/Shanghai")
	if err_ != nil {
		return errs.New(errs.CodeRunTime, err_)
	}
	tickBar := newCTPTickBar(layout, loc)
	nameGrps := groupNamesByYear(names)
	// 每组分别处理消费
	for _, names = range nameGrps {
		year := filepath.Base(filepath.Dir(names[0]))
		outPath := fmt.Sprintf("%s/%s.zip", opts.Out, year)
		if _, err_ := os.Stat(outPath); err_ == nil {
			// 已存在，跳过
			continue
		}
		log.Info("calc 1m kline from ticks", zap.String("year", year))
		totalNum := len(names) * core.StepTotal
		pBar := cliui.NewPrgBar(totalNum, "tickTo1m")
		err = colls.ParallelRun(names, worker.ConcurNum, func(_ int, name string) *errs.Error {
			if worker.tickDayOutOfRange(name, loc) {
				return nil
			}
			fileInPath := filepath.Join(dirPath, name)
			symbolDones := make(map[string]map[string]int)
			dayKlines := make(map[string][]*banexg.Kline)
			runErr := fsx.ReadZipCSVs(fileInPath, pBar, func(inPath string, fid int, file *zip.File, arg interface{}) *errs.Error {
				return build1mSymbolTick(inPath, fid, file, symbolDones, dayKlines, tickBar)
			}, nil)
			if report := formatDuplicateTickSymbols(symbolDones); report != "" {
				fmt.Printf("check duplicate: %s  %s\n", name, report)
			}
			worker.mergeDayKlines(dayKlines)
			return runErr
		})
		pBar.Close()
		log.Info("save 1m kline", zap.String("year", year))
		worker.klineLock.Lock()
		saveYear1m(opts.Out, year, worker.symKLines)
		worker.symKLines = make(map[string][]*banexg.Kline)
		worker.klineLock.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// newCTPTickBar parses one tick csv row (two supported layouts) into symbol, utc millisecond time and
// [price, volume, avgPrice, turnOver, openInt]; invalid rows give a zero time.
func newCTPTickBar(layout string, loc *time.Location) FuncTickBar {
	dayMSecs := int64(utils2.TFToSecs("1d") * 1000)
	nightMSecs := int64(3600 * 10 * 1000)  // utc时间，10小时后，即北京18:00后
	nightZeroMs := int64(3600 * 16 * 1000) // utc时间，16小时前，即北京24:00前
	return func(inPath string, row []string) (string, int64, [5]float64) {
		var symbol string
		var timeMS int64
		var arr [5]float64
		if len(row) >= 13 && len(row[0]) == 8 && len(row[2]) == 8 {
			// TradingDay,InstrumentID,UpdateTime,UpdateMillisec,LastPrice,Volume,BidPrice1,BidVolume1,
			// AskPrice1,AskVolume1,AveragePrice,Turnover,OpenInterest,[UpperLimitPrice,LowerLimitPrice]
			bidPrice1, _ := strconv.ParseFloat(row[6], 64)
			askPrice1, _ := strconv.ParseFloat(row[8], 64)
			avgPrice, _ := strconv.ParseFloat(row[10], 64)
			if bidPrice1 == 0 && askPrice1 == 0 && avgPrice == 0 {
				return "", 0, [5]float64{0, 0, 0, 0, 0}
			}
			symbol = row[1]
			dateStr := row[0] + " " + row[2]
			timeObj, err_ := time.ParseInLocation(layout, dateStr, loc)
			if err_ != nil {
				log.Error("invalid time", zap.String("date", dateStr), zap.String("name", inPath))
				return "", 0, [5]float64{0, 0, 0, 0, 0}
			}
			milliSecs, _ := strconv.ParseInt(row[3], 10, 64)
			timeMS = timeObj.UnixMilli() + milliSecs
			price, _ := strconv.ParseFloat(row[4], 64)
			volume, _ := strconv.ParseFloat(row[5], 64)
			turnOver, _ := strconv.ParseFloat(row[11], 64)
			openInt, _ := strconv.ParseFloat(row[12], 64)
			arr = [5]float64{price, volume, avgPrice, turnOver, openInt}
		} else {
			// InstrumentID,Time,LastPrice,Volume,BidPrice1,BidVolume1,
			// AskPrice1,AskVolume1,AveragePrice,Turnover,OpenInterest,[UpperLimitPrice,LowerLimitPrice]
			symbol = row[0]
			timeMS, _ = strconv.ParseInt(row[1], 10, 64)
			if timeMS == 0 {
				return "", 0, [5]float64{0, 0, 0, 0, 0}
			}
			price, _ := strconv.ParseFloat(row[2], 64)
			volume, _ := strconv.ParseFloat(row[3], 64)
			avgPrice, _ := strconv.ParseFloat(row[8], 64)
			turnOver, _ := strconv.ParseFloat(row[9], 64)
			openInt, _ := strconv.ParseFloat(row[10], 64)
			arr = [5]float64{price, volume, avgPrice, turnOver, openInt}
		}
		off := timeMS % dayMSecs
		if off > nightMSecs && off < nightZeroMs {
			// Night trading time, and before 24 o'clock, is the day before; It doesn't have to be a day, it could be Monday, it needs to be minus two days, 1 day for simplicity
			// 夜盘时间，且24点前，是日前的；不一定是一天，可能是周一，需要减两天，简单起见1天
			timeMS -= dayMSecs
		}
		return symbol, timeMS, arr
	}
}

// groupNamesByYear groups consecutive file names by their parent (year) folder.
func groupNamesByYear(names []string) [][]string {
	nameGrps := make([][]string, 0)
	var tmpNames []string
	oldYear := ""
	for _, name := range names {
		year := filepath.Base(filepath.Dir(name))
		if year != oldYear {
			if len(tmpNames) > 0 {
				nameGrps = append(nameGrps, tmpNames)
			}
			oldYear = year
			tmpNames = []string{name}
		} else {
			tmpNames = append(tmpNames, name)
		}
	}
	if len(tmpNames) > 0 {
		nameGrps = append(nameGrps, tmpNames)
	}
	return nameGrps
}

// tickDayOutOfRange reports whether the trading day encoded in the file name lies outside the worker's time filter.
func (w *TickWorker) tickDayOutOfRange(name string, loc *time.Location) bool {
	if w.TimeMSMin <= 0 && w.TimeMSMax <= 0 {
		return false
	}
	// 过滤范围之外的数据
	cleanName := strings.Split(filepath.Base(name), ".")[0]
	if len(cleanName) < 8 {
		return true
	}
	cleanName = cleanName[len(cleanName)-8:]
	timeObj, err_ := time.ParseInLocation("20060102", cleanName, loc)
	if err_ != nil {
		return false
	}
	timeMS := timeObj.UnixMilli()
	if w.TimeMSMin > 0 && timeMS < w.TimeMSMin {
		return true
	}
	return w.TimeMSMax > 0 && timeMS > w.TimeMSMax
}

// formatDuplicateTickSymbols describes the symbols present in more than one file of the day ("" when none).
func formatDuplicateTickSymbols(symbolDones map[string]map[string]int) string {
	var b strings.Builder
	for symbol, data := range symbolDones {
		if len(data) < 2 {
			continue
		}
		b.WriteString(fmt.Sprintf("%s \t", symbol))
		for fname, num := range data {
			b.WriteString(fmt.Sprintf("%s:%v ", fname, num))
		}
		b.WriteString("\t")
	}
	return b.String()
}

// mergeDayKlines adds one day's klines to the worker buffer. For the same target, on the same day, tick data may
// exist in multiple files, choose the one with the highest volume.
// 同一个标的，在同一天，tick数据可能存在于多个文件，选择成交量最高的那个
func (w *TickWorker) mergeDayKlines(dayKlines map[string][]*banexg.Kline) {
	symbolVolMap := make(map[string]map[string]float64)
	for key, items := range dayKlines {
		sumVol := float64(0)
		for _, k := range items {
			sumVol += k.Volume
		}
		parts := strings.Split(key, "_")
		symbol := strings.Join(parts[:len(parts)-1], "_")
		data, exist := symbolVolMap[symbol]
		if !exist {
			data = make(map[string]float64)
			symbolVolMap[symbol] = data
		}
		data[parts[len(parts)-1]] = sumVol
	}
	w.klineLock.Lock()
	defer w.klineLock.Unlock()
	for key, data := range symbolVolMap {
		suffix, vol := "", -1.0
		for sf, volume := range data {
			if volume > vol {
				suffix = sf
				vol = volume
			}
		}
		oldData := w.symKLines[key]
		w.symKLines[key] = append(oldData, dayKlines[key+"_"+suffix]...)
	}
}

func saveYear1m(outDir, year string, symKLines map[string][]*banexg.Kline) {
	if len(symKLines) == 0 || year == "" {
		return
	}
	outPath := fmt.Sprintf("%s/%s.zip", outDir, year)
	out, err := os.Create(outPath)
	if err != nil {
		log.Error("create 1m zip fail", zap.String("year", year), zap.Error(err))
		return
	}
	defer out.Close()
	zipWriter := zip.NewWriter(out)
	defer zipWriter.Close()
	sylDupMap := make(map[string][2]int)
	for symbol, items := range symKLines {
		outWriter, err_ := zipWriter.Create(symbol + ".csv")
		if err_ != nil {
			log.Error("create in zip fail", zap.String("year", year),
				zap.String("symbol", symbol), zap.Error(err))
			continue
		}
		sort.Slice(items, func(i, j int) bool {
			return items[i].Time < items[j].Time
		})
		rows := make([][]string, 0, len(items))
		duplicateNum := 0
		lastMS := int64(0)
		afterVol := false // 过滤前面成交量为0的K线
		for _, bar1m := range items {
			if bar1m.Time == lastMS {
				duplicateNum += 1
				continue
			}
			if !afterVol && bar1m.Volume == 0 {
				continue
			}
			afterVol = true
			lastMS = bar1m.Time
			fltArr := []float64{bar1m.Open, bar1m.High, bar1m.Low, bar1m.Close, bar1m.Volume, bar1m.BuyVolume}
			row := make([]string, 0, 7)
			row = append(row, strconv.FormatInt(bar1m.Time, 10))
			for _, val := range fltArr {
				valStr := strconv.FormatFloat(math.Round(val*1000)/1000, 'f', -1, 64)
				row = append(row, valStr)
			}
			rows = append(rows, row)
		}
		if duplicateNum > 0 {
			sylDupMap[symbol] = [2]int{len(rows), duplicateNum}
		}
		csvWriter := csv.NewWriter(outWriter)
		err_ = csvWriter.WriteAll(rows)
		if err_ != nil {
			log.Error("write to zip fail", zap.String("year", year),
				zap.String("symbol", symbol), zap.Int("num", len(items)), zap.Error(err))
		}
		csvWriter.Flush()
	}
	if len(sylDupMap) > 0 {
		var b strings.Builder
		for syl, tup := range sylDupMap {
			b.WriteString(fmt.Sprintf("%s num=%v dup=%v\t\t", syl, tup[0], tup[1]))
		}
		fmt.Print(b.String())
	}
}

type tkInfo struct {
	symbol   string
	timeMS   int64   // 13位毫秒时间戳
	price    float64 // latest price 最新价格
	volume   float64 // Cumulative daily volume 累计日成交量
	avgPrice float64 // 平均价格
	turnOver float64 // 换手率
	openInt  float64 // 持仓量
}

func build1mSymbolTick(inPath string, fid int, file *zip.File, dones map[string]map[string]int,
	dayKlines map[string][]*banexg.Kline, tickBar FuncTickBar) *errs.Error {
	if !IsRawContract(file.Name) {
		return nil
	}
	fReader, err_ := file.Open()
	if err_ != nil {
		return errs.New(errs.CodeIOReadFail, err_)
	}
	rows, err_ := csv.NewReader(fReader).ReadAll()
	if err_ != nil {
		return errs.New(errs.CodeIOReadFail, err_)
	}
	// 文件名内可能有多个symbol的tick信息，这里进行排序
	var rawSyls = make(map[string]bool)
	var counts = make(map[string]int)
	ticks := make([]*tkInfo, 0, len(rows))
	for _, row := range rows {
		symbol, timeMS, arr := tickBar(inPath, row)
		if timeMS == 0 {
			continue
		}
		// 检查是否是原始合约编号，跳过组合数据
		isRaw, rawChk := rawSyls[symbol]
		if !rawChk {
			isRaw = IsRawContract(symbol)
			rawSyls[symbol] = isRaw
		}
		if !isRaw {
			continue
		}
		count, _ := counts[symbol]
		counts[symbol] = count + 1
		ticks = append(ticks, &tkInfo{symbol: symbol, timeMS: timeMS, price: arr[0], volume: arr[1],
			avgPrice: arr[2], turnOver: arr[3], openInt: arr[4]})
	}
	for key, num := range counts {
		items, _ := dones[key]
		if items == nil {
			items = make(map[string]int)
			dones[key] = items
		}
		items[file.Name] = num
	}
	if len(ticks) == 0 {
		return nil
	}
	sort.Slice(ticks, func(i, j int) bool {
		a, b := ticks[i], ticks[j]
		if a.symbol != b.symbol {
			return a.symbol <= b.symbol
		} else {
			return a.timeMS <= b.timeMS
		}
	})
	sumVol := ticks[0].volume
	var bar1m *banexg.Kline
	var oldKey string
	saveBar := func() {
		if bar1m == nil {
			return
		}
		barRows, _ := dayKlines[oldKey]
		if barRows == nil {
			barRows = make([]*banexg.Kline, 0, 2000)
		}
		newSumVol := bar1m.Volume
		bar1m.Volume -= sumVol
		dayKlines[oldKey] = append(barRows, bar1m)
		sumVol = newSumVol
	}
	oldMinMS := int64(0)
	minGapMSecs := int64(300000) // 间隔超过5分钟，且成交量下降，是切换盘口
	// 对排序后的tick合并为K线
	for _, t := range ticks {
		curMinMS := utils2.AlignTfMSecs(t.timeMS, 60000)
		price, volume := t.price, t.volume
		keyValid := strings.HasPrefix(oldKey, t.symbol+"_")
		if bar1m == nil || oldMinMS == 0 || curMinMS > oldMinMS || !keyValid {
			saveBar()
			if !keyValid {
				oldKey = fmt.Sprintf("%s_%v", t.symbol, fid)
				sumVol = volume
			}
			if volume < sumVol {
				if curMinMS-oldMinMS >= minGapMSecs {
					// 日盘/夜盘切换，累计成交量归0
					sumVol = volume
				} else {
					// 有些数据时间错了，提早了2分钟，但成交量正确，跳过异常数据
					log.Warn("skip volume invalid", zap.Float64("old", sumVol), zap.Float64("new", volume),
						zap.Time("time", time.UnixMilli(curMinMS)), zap.String("nm", oldKey))
					continue
				}
			}
			oldMinMS = curMinMS
			bar1m = &banexg.Kline{Time: curMinMS, Open: price, High: price, Low: price, Close: price,
				Volume: volume, BuyVolume: t.openInt}
		} else {
			if volume < sumVol {
				if volume == 0 && t.avgPrice == 0 && t.turnOver == 0 {
					// 部分tick，成交量、均价、换手率均为0，是无效的，需要跳过
					continue
				}
				log.Warn("volume may invalid", zap.Float64("old", sumVol), zap.Float64("new", volume),
					zap.Time("time", time.UnixMilli(curMinMS)), zap.String("nm", oldKey))
				continue
			}
			if volume > bar1m.Volume {
				if bar1m.Volume <= sumVol {
					// 开盘价取时间段内第一次有成交量的价格
					bar1m.Open = price
					bar1m.High = price
					bar1m.Low = price
				} else if price > bar1m.High {
					bar1m.High = price
				} else if price < bar1m.Low {
					bar1m.Low = price
				}
				bar1m.Close = price
				bar1m.Volume = volume
				bar1m.BuyVolume = t.openInt
			}
		}
	}
	saveBar()
	return nil
}
