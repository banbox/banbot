# WP17 研究体验完善

## 完成项

1. Web 和 MCP 回测预检按显式品种、运行周期和请求时间窗查询本地 K 线覆盖。支持按物理存储周期合并已覆盖区间，并展示首尾和中间缺口。缺口链接进入对应品种与时间窗的下载预览。
2. 回测详情和对比页支持买入持有曲线叠加和 CSV 导出。基准取选定品种在报告窗口内的完整日线收盘价，相对第一根有效收盘价计算收益，省略费用、资金费、滑点和杠杆。对比基准沿用第一份报告的窗口。
3. 报告首屏展示可用的 BanBot 版本、策略源码摘要、配置与输入快照指纹、数据范围、展示时区、成本配置、总手续费及墙钟耗时。旧报告缺少证据的字段留空，对比页提示输入一致性未知。
4. 资产曲线与采样回撤共享时间选区。拖动选区或填写时间后，订单表按区间重叠筛选，K 线按同一窗口取数。订单行可以定位到 K 线。完整资产图继续提供原有系列和操作。
5. 优化试验表和热力图的成功及零成交试验进入对应试验报告。试验可向新建页传递策略配置、参数、品种及窗口。失败试验保留原错误详情，也可进入草稿。
6. 数据概览和品种详情可以按 K 线区段新建回测。品种详情也支持选择周期与自定义日期，再打开预填的可编辑配置。

## 改动文件

- 开发端 `web/dev/research_{coverage,draft,report,test}.go`，以及 `web/dev/{bt_ext,common,mcp_tools,optimize,preflight,service_preflight,service_reports}.go` 中的接线和运行信息记录。
- 优化只读产物 `opt/{hyper_opt,web_trials,web_trials_test}.go`。工作台试验增加策略配置和根品种快照，列表响应仍使用精简的试验行。
- 前端 `web/ui/src/lib/backtest/research.ts`、`web/ui/src/lib/optimize/TrialReport.svelte`、`web/ui/src/lib/results/{BenchmarkControl,ResearchChart}.svelte`、`web/ui/src/lib/results/research.{ts,test.mjs}`。
- 路由 `web/ui/src/routes/(dev)/backtest/{new,item,compare}/+page.svelte`、`web/ui/src/routes/(dev)/data/{+page.svelte,item/+page.svelte}`、`web/ui/src/routes/(dev)/optimize/+page.svelte` 及中英文消息。
- 项目文档 `doc/project/08_entry_opt_web_rpc.md`。

## 验证结果

- `go build ./...` 通过。
- `TMPDIR=/private/tmp go test ./web/dev ./web/base ./opt ./entry -skip '^TestWP12WebBasicAuth$' -count=1 -timeout=120s` 通过。覆盖缺口裁切与合并、半开边界、缺失价格与未完成日线、YAML 指纹、旧试验与新试验的草稿及原对比接口合同。
- 完整相关 Go 测试中，范围外的 `TestWP12WebBasicAuth` 报告 `WWW-Authenticate` challenge 格式不符。WP17 保留了该鉴权实现和测试。
- `web/ui` 隔离副本的 `npm run build` 通过。该副本将类型检查的 `$lib` 路径指向本地源码和生成翻译后，`npm run check` 为 0 个错误、14 个既有警告。报告和研究模块的 Node 测试共 18 项通过。
- Chrome 使用模拟 API 验证了首屏运行信息、可见的资产／回撤／基准曲线、CSV 按钮、旧快照提示及试验和数据预填入口。实际抓到的订单与 K 线请求使用相同的 Unix 毫秒边界。

## 未完成与边界

- 预检以数据库已登记的本地 K 线覆盖为证据，动态选币、预热、策略运行时扩展时序与因子归档需要各自的读取证据。数据检查超时或数据库身份不匹配时返回未完整核实。
- 输入指纹标识已归档的配置、可用源码及版本证据和任务范围。行情内容、源代码之外的构建输入以及旧运行未归档的证据无法比对。完整数据身份和撮合结果复验需要运行时产物提供额外证据。
- 优化原试验只保存绩效与可能存在的资产序列。逐笔订单需要从草稿提交独立回测。旧试验用组标识和可用参数重建草稿，历史滚动窗口中未记录的组合上下文无法恢复。
- 未在真实行情库执行下载、优化和回测全流程。未撤销已有功能或性能优化。
