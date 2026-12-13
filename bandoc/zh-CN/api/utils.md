# 工具包

原 `utils` 包已不存在，其函数按职责拆入下列专职包。调用处使用包名限定，例如 `fsx.Exists(path)`。本页只列主要导出项，完整签名以源码为准；错误返回大多是 `*errs.Error`（`github.com/banbox/banexg/errs`）。

| 包 | 职责 |
| --- | --- |
| `fsx` | 文件、目录、CSV、gob、字体、zip、YAML 合并 |
| `stats` | 收益风险指标、数值辅助、聚类、资产评分 |
| `stats/corr` | 相关性矩阵及热力图 |
| `textx` | 字符串、哈希、文本判断 |
| `colls` | 泛型切片与映射、并行执行 |
| `sysx` | 系统、网络、加密、性能剖析 |
| `cliui` | 终端交互与进度条 |
| `banio` | 加密 TCP 连接、服务端/客户端、键值与网络锁、行情线协议 |
| `sched` | cron 表达式与调度器接口 |
| `notify`、`notify/mail` | 通知消息与端口接口；SMTP 邮件 |
| `calendar`、`calendar/ohlcv` | 纯日历包；在日历上合成 K 线 |

## fsx：文件

- 路径：`Exists(path) bool`、`EnsureDir(dir, perm) error`、`Copy(src, dst)`、`CopyDir(src, dst)`、`CopyDirExcluding(src, dst, excludes...)`、`CopySymLink`、`MovePath(src, tgt)`、`RemovePath(path, recursive)`、`FindSubPath(parDir, tgtName, maxDepth) (string, error)`、`GetFilesWithPrefix(path)`、`CreateNumFile(outDir, prefix, ext)`（创建带递增序号的文件）
- 读：`ReadCSV(path) ([][]string, *errs.Error)`、`ReadTextFile(path)`、`ReadFileTail(path, size, end)`、`ReadFileRange(path, size, offset)`、`ReadFileObjRange(file, size, offset)`、`GetFontData(name)`、`GetOpenFont(name)`
- 写：`WriteFile(path, data)`、`WriteCsvFile(path, rows, compress)`（compress 为 true 时写 zip）、`KlineToStr(klines, loc) [][]string`（K 线转 CSV 行）
- gob 与 YAML：`EncodeGob(path, data)` / `DecodeGobFile(path, data)`；`MergeYamlStr(paths []string, skips ...string) (string, error)` 按顺序合并多个 YAML 文件
- zip：`FindPathNames(inPath, suffix)`、`ReadZipCSVs(inPath, pBar *cliui.PrgBar, handle FuncReadZipItem, arg)` 逐个读取 zip 内的 CSV

## stats：统计与指标

- 收益风险：`SharpeRatioBy` / `SharpeRatioSmart` / `SharpeRatioAdv`、`SortinoRatioBy` / `SortinoRatioSmart` / `SortinoRatioAdv`，参数为 `(moReturns []float64, riskFree float64, periods int, annualize bool)`，Adv 版多一个 `smart`；每个都有 `Dec*` 的 decimal 版本。`CalcExpectancy(profits) (期望, 期望比率)`、`CalcMaxDrawDown(profits, initBalance)`（返回回撤比例、回撤额、最大值/最小值索引及两个值）、`CalcDrawDown(reals, viewNum)`、`AutoCorrPenalty(returns)`、`StdDevVolatility(data, rate)`、`NearScore(x, mid, rate)`
- Ulcer：`UlcerAccumulator`（`Add`、`ReplaceLast`、`Performance(elapsedYears, annualRiskFree)`）、`CalcUlcerPerformance(nav, ...)`、`CalcUlcerPerformanceByReturns(returns, ...)`
- decimal：`DecPow`、`DecArithMean`、`DecStdDev`、`DecFinaGeomMean`、`DecArrToFloats` / `FloatsToDecArr`
- 数值：`IsFinite`、`NanInfTo(v, to)`、`EqualNearly(a, b)`、`EqualIn(a, b, thres)`、`NumSign`、`ToFloat64` / `ConvertFloat64`、`ToInt64` / `ConvertInt64`、`GcdInts`、`NormalizeFloat64`、`ArgSortDesc`
- 聚类：`KMeansVals(vals, num) *ClusterRes`
- 资产评分：`CalcAssetActivityScore`、`CalcAssetStabilityScore` / `CalcAssetStabilityScore32`、`CalcAssetLinearScore`、`CalcAssetDrawDownScore`

`stats/corr`：`CalcCorrMat(arrLen, dataArr [][]float64, useChgRate) (*mat.SymDense, []float64, error)` 计算相关矩阵；`GenCorrImg(m, title, names, fontName, fontSize) ([]byte, error)` 生成热力图图片字节；`CalcEnvsCorr(envs []*ta.BarEnv, hisNum)` 对指标环境的收盘序列计算相关矩阵。

## textx：文本

`SplitSolid(text, sep, unique) []string`（拆分并丢弃空项）、`SplitToMap(text, sep) map[string]bool`、`SplitLines`、`SnakeToCamel`、`PadCenter(s, width, padText)`、`RandomStr(length)`、`HashToAlphaNum(s, length)`、`MD5(data) string`、`FormatWithMap(text, args map[string]interface{})`（按 `{key}` 或 `{key:格式}` 占位替换）、`PrintErr(e error) string`、`MapToStr[T]` / `ArrToStr[T]`（带浮点精度的文本化）、`MaskDBUrl(url)`（隐藏连接串中的密码）、`IsTextContent(data []byte) bool`。

## colls：泛型集合

- 映射：`KeysOfMap`、`MapKeys(m, sorted) iter.Seq`、`ValsOfMap`、`CutMap(m, keys...)`、`DeepCopyMap(dst, src)`
- 切片：`UnionArr(arrs...)`、`GetAddsRemoves(news, olds)`（返回新增与删除项）、`ConvertArr(arr, doMap)`、`ArrToMap(arr, doMap) map[K][]T`、`RemoveFromArr(arr, it, num)`、`UniqueItems(arr)`（返回去重结果与重复项）
- 并发：`ParallelRun(items, concurNum, handle func(int, T) *errs.Error) *errs.Error` 以固定并发度处理切片；`ReadChanBatch(c, withNil)` 一次取出通道里已有的元素

倒序请用标准库 `slices.Reverse`。

## sysx：系统

`Setup()` 把系统语言写入 `core.SysLang`；`GetSystemLanguage()`；`IsDocker()`；`Check(err)`（非 nil 时 panic）；`DoHttp(client, req) *banexg.HttpRes`；`EncryptData(data, keyStr)` / `DecryptData(data, keyStr)`；`IntToBytes(n uint32)`；`ReadScanner(out io.ReadCloser) *bufio.Scanner`；`StartCpuProfile(path, port)` 与 `StartCpuProfileScoped(path, port) (stop func(), err)` 启动 CPU 剖析。

## cliui：终端交互

- `ReadInput(tips []string) (string, error)`、`ReadConfirm(tips, ok, fail string, exitAny bool) bool`
- `OpenBrowser(url)`、`OpenBrowserDelay(url, delayMS)`
- `NewPrgBar(totalNum, title) *PrgBar`（`Add`、`NewJob(num) *PrgBarJob`、`Close`）
- `NewStagedPrg(tasks []string, weights []float64) *StagedPrg`：分阶段加权进度，`SetProgress(task, progress)`、`AddTrigger(name, cb FnTaskPrg)`、`DelTrigger`、`SetMinInterval(intvMSecs)`；`PrgCB` 为 `func(done, total int)`

data、opt、orm 中的长任务通过这些进度类型汇报进度，传 nil 表示不显示。

## banio：加密连接与线协议

- 连接：`BanConn`（实现 `IBanConn`）包装一个 `net.Conn`，读写 `IOMsg`（`Action` + 数据，`Marshal(aesKey)` 得到加密的 `IOMsgRaw`）；带 AES 密钥（`SetAesKey`）、按 key 保存的连接数据（`SetData`/`GetData`/`PopData`）、请求应答等待（`SetWait`、`WaitResult`、`SendWaitRes`）、`RunForever`、`LoopPingContext` 心跳与 `Close`/`Stop`/`Join`
- 服务端：`NewBanServer(addr, aesKey) *ServerIO`（同 `NewServerIO`），`RunForever(intvSecs, timeoutSecs)`、`Broadcast(msg)`、`SetVal(*KeyValExpire)` / `GetVal(key)` 键值存取、`ConnectionsSnapshot`、`Stop`/`Join`
- 客户端：`NewClientIOWithContext(ctx, addr, aesKey) (*ClientIO, *errs.Error)`、`NewClientIOWithState(state *core.State, addr, aesKey, contexts...)`；`GetVal(key, timeout)`、`SetVal`
- 全局辅助：`HasBanConn()`、`GetServerData(key)`、`SetServerData(*KeyValExpire)`、`GetNetLock(key, timeout) (int32, *errs.Error)` 与 `DelNetLock(key, lockVal)`，用于多进程间互斥（经 `core.State` 的连接）
- 二进制编解码：`Enc`（`U8/U16/U32/F64/Uvarint/Varint/Str/Raw/AppendValue`）与 `Dec`（`NewDec(b)` 及对应读取方法，`Err()` 报告首个错误）
- 行情线协议：`Topic`、`FrameHeader`（`Append`、`ParseFrameHeader`）、`Frame`、`TopicsMsg(unsub, topics)`、`WireMsg(body)`；`ServerIO.WireTopic/WireField/WireWanted/BroadcastFrame` 与 `BanConn.WireReady/WireError/WirePeerVersion/WireDrops` 用于按主题订阅和帧广播

## sched：调度

`NewCronScheduler(exp) (cron.Schedule, error)`、`NewCronSchedulerWithLocation(exp, loc)`、`CronAlign(scd, stamp) time.Time`；任务调度器接口 `Scheduler`，由 `NewScheduler(locations...)` 或 `NewSchedulerWithConfig(location, lang)` 创建。`Runtime.Scheduler()` 返回任务自己的调度器。

## notify 与 notify/mail

`notify` 定义通知消息与端口：`Message`（`FromMap`、`Values`）、`Notifier` 接口、`Func` 适配器、`Send(n, msg)` / `SendMap(n, values)`，以及供渠道读取订单、钱包、脚本状态的接口（`OrderManagerInterface`、`WalletInfoProvider`、`ScriptCommandProvider`、`ScriptBinder`）和 `SignalOrderMsg`。渠道实现见 [rpc](rpc.md)。

`notify/mail`：`NewMailSender(host, port, username, password) *MailSender`，`SendMail(from, to []string, subject, body string, attachments []Attachment, isHTML bool) error`。

## calendar 与 calendar/ohlcv

`calendar` 只依赖标准库，用法见[交易日历与时段](../guide/calendar_sessions.md)：`New(days, tz, opt) (*Calendar, error)`、`NewFromTemplates(spec, opt)`、`ExpandTemplates`、`NewRegistry()`（`Get/Set/Delete/IDs`）；`Calendar` 的 `IsOpen`、`NextOpen`、`PrevClose`、`TradingDay`、`SessionAt`、`Days(from, to)`、`Is24x7`；`Calendar.Bind(tfMS) Grid` 得到按周期分桶的 `Grid`（`Align`、`BarEnd`、`Next`、`Prev`、`Count`、`Bucket` 等）；年化辅助 `DaysPerYear`、`PeriodsPerYear`、`UnionTradingDay`；UTC 日期与时段辅助（`NamedSession`、`InUTCWindow`、`NthWeekdayOfMonthUTC` 等）；周期取整 `RoundSecsTF(secs) string` 与 `SecsToTfNum(secs) (string, int)`。

`calendar/ohlcv`（依赖 banexg）：`BuildOHLCV(arr, toTFMSecs, preFire, resOHLCV, fromTFMS, cal *calendar.Calendar)` 把小周期 K 线按日历合成大周期；`FillOHLCVLacks(bars, startMS, endMS, tfMSecs)` 补齐缺失的 K 线并返回补齐数；`RegisterTimeframes()` 向 banexg 周期表追加 banbot 专用周期 `ws`（5 秒）。
