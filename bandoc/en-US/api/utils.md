# Utility packages

The former `utils` package no longer exists; its functions live in the focused packages below. Call sites qualify with the package name, for example `fsx.Exists(path)`. This page lists the main exported items only; the source is authoritative for full signatures. Most error returns are `*errs.Error` (`github.com/banbox/banexg/errs`).

| Package | Role |
| --- | --- |
| `fsx` | Files, directories, CSV, gob, fonts, zip, YAML merge |
| `stats` | Return/risk metrics, numeric helpers, clustering, asset scores |
| `stats/corr` | Correlation matrix and heat map |
| `textx` | Strings, hashes, text checks |
| `colls` | Generic slices and maps, parallel execution |
| `sysx` | System, network, encryption, profiling |
| `cliui` | Terminal interaction and progress bars |
| `banio` | Encrypted TCP connections, server/client, key-value store and net locks, market wire protocol |
| `sched` | Cron expressions and the scheduler interface |
| `notify`, `notify/mail` | Notification messages and port interfaces; SMTP mail |
| `calendar`, `calendar/ohlcv` | Pure calendar package; K-line aggregation on calendars |

## fsx: files

- Paths: `Exists(path) bool`, `EnsureDir(dir, perm) error`, `Copy(src, dst)`, `CopyDir(src, dst)`, `CopyDirExcluding(src, dst, excludes...)`, `CopySymLink`, `MovePath(src, tgt)`, `RemovePath(path, recursive)`, `FindSubPath(parDir, tgtName, maxDepth) (string, error)`, `GetFilesWithPrefix(path)`, `CreateNumFile(outDir, prefix, ext)` (creates a file with the next sequence number)
- Read: `ReadCSV(path) ([][]string, *errs.Error)`, `ReadTextFile(path)`, `ReadFileTail(path, size, end)`, `ReadFileRange(path, size, offset)`, `ReadFileObjRange(file, size, offset)`, `GetFontData(name)`, `GetOpenFont(name)`
- Write: `WriteFile(path, data)`, `WriteCsvFile(path, rows, compress)` (writes a zip when compress is true), `KlineToStr(klines, loc) [][]string` (K-lines to CSV rows)
- gob and YAML: `EncodeGob(path, data)` / `DecodeGobFile(path, data)`; `MergeYamlStr(paths []string, skips ...string) (string, error)` merges several YAML files in order
- zip: `FindPathNames(inPath, suffix)`, `ReadZipCSVs(inPath, pBar *cliui.PrgBar, handle FuncReadZipItem, arg)` reads the CSVs inside zip files one by one

## stats: statistics and metrics

- Return/risk: `SharpeRatioBy` / `SharpeRatioSmart` / `SharpeRatioAdv` and `SortinoRatioBy` / `SortinoRatioSmart` / `SortinoRatioAdv`, with parameters `(moReturns []float64, riskFree float64, periods int, annualize bool)` (the Adv form adds `smart`); each has a `Dec*` decimal variant. `CalcExpectancy(profits) (expectancy, ratio)`, `CalcMaxDrawDown(profits, initBalance)` (returns drawdown rate, drawdown amount, max/min indexes and both values), `CalcDrawDown(reals, viewNum)`, `AutoCorrPenalty(returns)`, `StdDevVolatility(data, rate)`, `NearScore(x, mid, rate)`
- Ulcer: `UlcerAccumulator` (`Add`, `ReplaceLast`, `Performance(elapsedYears, annualRiskFree)`), `CalcUlcerPerformance(nav, ...)`, `CalcUlcerPerformanceByReturns(returns, ...)`
- decimal: `DecPow`, `DecArithMean`, `DecStdDev`, `DecFinaGeomMean`, `DecArrToFloats` / `FloatsToDecArr`
- Numeric: `IsFinite`, `NanInfTo(v, to)`, `EqualNearly(a, b)`, `EqualIn(a, b, thres)`, `NumSign`, `ToFloat64` / `ConvertFloat64`, `ToInt64` / `ConvertInt64`, `GcdInts`, `NormalizeFloat64`, `ArgSortDesc`
- Clustering: `KMeansVals(vals, num) *ClusterRes`
- Asset scores: `CalcAssetActivityScore`, `CalcAssetStabilityScore` / `CalcAssetStabilityScore32`, `CalcAssetLinearScore`, `CalcAssetDrawDownScore`

`stats/corr`: `CalcCorrMat(arrLen, dataArr [][]float64, useChgRate) (*mat.SymDense, []float64, error)` computes a correlation matrix; `GenCorrImg(m, title, names, fontName, fontSize) ([]byte, error)` renders a heat map to image bytes; `CalcEnvsCorr(envs []*ta.BarEnv, hisNum)` computes the matrix of the close series of indicator environments.

## textx: text

`SplitSolid(text, sep, unique) []string` (split and drop empty items), `SplitToMap(text, sep) map[string]bool`, `SplitLines`, `SnakeToCamel`, `PadCenter(s, width, padText)`, `RandomStr(length)`, `HashToAlphaNum(s, length)`, `MD5(data) string`, `FormatWithMap(text, args map[string]interface{})` (replaces `{key}` or `{key:format}` placeholders), `PrintErr(e error) string`, `MapToStr[T]` / `ArrToStr[T]` (text form with float precision), `MaskDBUrl(url)` (hides the password in a connection string), `IsTextContent(data []byte) bool`.

## colls: generic collections

- Maps: `KeysOfMap`, `MapKeys(m, sorted) iter.Seq`, `ValsOfMap`, `CutMap(m, keys...)`, `DeepCopyMap(dst, src)`
- Slices: `UnionArr(arrs...)`, `GetAddsRemoves(news, olds)` (added and removed items), `ConvertArr(arr, doMap)`, `ArrToMap(arr, doMap) map[K][]T`, `RemoveFromArr(arr, it, num)`, `UniqueItems(arr)` (returns the de-duplicated result and the duplicates)
- Concurrency: `ParallelRun(items, concurNum, handle func(int, T) *errs.Error) *errs.Error` processes a slice with a fixed concurrency; `ReadChanBatch(c, withNil)` drains the elements already available in a channel

Use the standard library `slices.Reverse` to reverse a slice.

## sysx: system

`Setup()` writes the system language to `core.SysLang`; `GetSystemLanguage()`; `IsDocker()`; `Check(err)` (panics on non-nil); `DoHttp(client, req) *banexg.HttpRes`; `EncryptData(data, keyStr)` / `DecryptData(data, keyStr)`; `IntToBytes(n uint32)`; `ReadScanner(out io.ReadCloser) *bufio.Scanner`; `StartCpuProfile(path, port)` and `StartCpuProfileScoped(path, port) (stop func(), err)` start CPU profiling.

## cliui: terminal interaction

- `ReadInput(tips []string) (string, error)`, `ReadConfirm(tips, ok, fail string, exitAny bool) bool`
- `OpenBrowser(url)`, `OpenBrowserDelay(url, delayMS)`
- `NewPrgBar(totalNum, title) *PrgBar` (`Add`, `NewJob(num) *PrgBarJob`, `Close`)
- `NewStagedPrg(tasks []string, weights []float64) *StagedPrg`: weighted staged progress with `SetProgress(task, progress)`, `AddTrigger(name, cb FnTaskPrg)`, `DelTrigger`, `SetMinInterval(intvMSecs)`; `PrgCB` is `func(done, total int)`

Long tasks in data, opt and orm report progress through these types; pass nil to show nothing.

## banio: encrypted connections and wire protocol

- Connection: `BanConn` (implements `IBanConn`) wraps a `net.Conn` and reads/writes `IOMsg` (`Action` + data; `Marshal(aesKey)` yields the encrypted `IOMsgRaw`); it has an AES key (`SetAesKey`), per-key connection data (`SetData`/`GetData`/`PopData`), request/response waiting (`SetWait`, `WaitResult`, `SendWaitRes`), `RunForever`, the `LoopPingContext` heartbeat and `Close`/`Stop`/`Join`
- Server: `NewBanServer(addr, aesKey) *ServerIO` (same as `NewServerIO`), `RunForever(intvSecs, timeoutSecs)`, `Broadcast(msg)`, key-value access `SetVal(*KeyValExpire)` / `GetVal(key)`, `ConnectionsSnapshot`, `Stop`/`Join`
- Client: `NewClientIOWithContext(ctx, addr, aesKey) (*ClientIO, *errs.Error)`, `NewClientIOWithState(state *core.State, addr, aesKey, contexts...)`; `GetVal(key, timeout)`, `SetVal`
- Global helpers: `HasBanConn()`, `GetServerData(key)`, `SetServerData(*KeyValExpire)`, `GetNetLock(key, timeout) (int32, *errs.Error)` and `DelNetLock(key, lockVal)` for mutual exclusion across processes (through the connection held by `core.State`)
- Binary codec: `Enc` (`U8/U16/U32/F64/Uvarint/Varint/Str/Raw/AppendValue`) and `Dec` (`NewDec(b)` with matching readers; `Err()` reports the first error)
- Market wire protocol: `Topic`, `FrameHeader` (`Append`, `ParseFrameHeader`), `Frame`, `TopicsMsg(unsub, topics)`, `WireMsg(body)`; `ServerIO.WireTopic/WireField/WireWanted/BroadcastFrame` and `BanConn.WireReady/WireError/WirePeerVersion/WireDrops` serve topic subscription and frame broadcast

## sched: scheduling

`NewCronScheduler(exp) (cron.Schedule, error)`, `NewCronSchedulerWithLocation(exp, loc)`, `CronAlign(scd, stamp) time.Time`; the job scheduler interface `Scheduler` is created by `NewScheduler(locations...)` or `NewSchedulerWithConfig(location, lang)`. `Runtime.Scheduler()` returns a task's own scheduler.

## notify and notify/mail

`notify` defines notification messages and ports: `Message` (`FromMap`, `Values`), the `Notifier` interface, the `Func` adapter, `Send(n, msg)` / `SendMap(n, values)`, the interfaces channels use to read orders, wallets and script state (`OrderManagerInterface`, `WalletInfoProvider`, `ScriptCommandProvider`, `ScriptBinder`) and `SignalOrderMsg`. Channel implementations are in [rpc](rpc.md).

`notify/mail`: `NewMailSender(host, port, username, password) *MailSender`, `SendMail(from, to []string, subject, body string, attachments []Attachment, isHTML bool) error`.

## calendar and calendar/ohlcv

`calendar` depends only on the standard library; see [trading calendars and sessions](../guide/calendar_sessions.md): `New(days, tz, opt) (*Calendar, error)`, `NewFromTemplates(spec, opt)`, `ExpandTemplates`, `NewRegistry()` (`Get/Set/Delete/IDs`); on `Calendar`: `IsOpen`, `NextOpen`, `PrevClose`, `TradingDay`, `SessionAt`, `Days(from, to)`, `Is24x7`; `Calendar.Bind(tfMS) Grid` gives the per-timeframe `Grid` (`Align`, `BarEnd`, `Next`, `Prev`, `Count`, `Bucket`, ...); annualization helpers `DaysPerYear`, `PeriodsPerYear`, `UnionTradingDay`; UTC date and session helpers (`NamedSession`, `InUTCWindow`, `NthWeekdayOfMonthUTC`, ...); timeframe rounding `RoundSecsTF(secs) string` and `SecsToTfNum(secs) (string, int)`.

`calendar/ohlcv` (depends on banexg): `BuildOHLCV(arr, toTFMSecs, preFire, resOHLCV, fromTFMS, cal *calendar.Calendar)` aggregates small-timeframe K-lines into a larger one on a calendar; `FillOHLCVLacks(bars, startMS, endMS, tfMSecs)` fills missing K-lines and returns the number filled; `RegisterTimeframes()` adds the banbot-specific timeframe `ws` (5 seconds) to the banexg timeframe table.
