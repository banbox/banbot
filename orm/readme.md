# 数据库概述
数据分为任意时序数据、交易/账户状态和 UI 任务元数据。
时序存储支持 QuestDB（PGWire）与 TimescaleDB；K 线是默认 series，`DataSeries.Values map[string]any` 同时传递扩展列与自定义字段，保留具体类型、NULL 和缺失键。`sranges` 记录已下载/无数据区间，允许数据不连续。
为确保灵活性，交易数据(ormo)和UI相关数据(ormu)使用独立的sqlite文件存储。  
ormo/ormu依赖orm，不可反向依赖，避免出现依赖环

根包 `orm` 只含运行时模型与纯逻辑；实现按 `storage`→`calendarstore`→`catalog`→`roll`→`adjust`→`series`→`download`→`refdata`→`fin`→`archive`→`schemas` 自底向上分包（`internal/archtest` 守卫方向），领域方法挂在各包的 `Store`（`series.On(q).Read(...)`）。共享的测试替身与夹具不在生产包内：放在测试支撑包 `orm/ormtest`（只依赖根包，各包内部测试也可 import）、`orm/storage/storagetest`、`orm/catalog/catalogtest`、`orm/adjust/adjusttest`、`orm/series/seriestest`，只被测试 import（`TestTestSupportOnlyImportedByTests` 守卫）；包的内部测试（`package X`）不能 import 自己的 `Xtest`（循环），只携带需要未导出状态的少量夹具（`fixtures_test.go`、`export_test.go`），其余测试写成外部测试包（`package X_test`）。

因子历史读取需要区分 latest-value 的 `static-approximation` 和严格 PIT 版本/可见性证据。`RecordToSeries` 转换借用 Values，不代替异步队列所需的独立复制。QuestDB WAL 写后读需等待目标可见；表替换必须先验证快照，超时保留恢复标记。共享执行账户的 MemoryStore/SQL ledger 与 ormo 的时序订单投影有不同职责。

子包 `readmodel`（只读目录/覆盖读模型）、`qdbx`（QuestDB 表租约、写后读可见性等待、已验证的表替换）、`sqlitex`（ormo/ormu 共用的 SQLite 基础设施）不在上述堆叠内。完整说明见 [doc/project/02_data_storage.md](../doc/project/02_data_storage.md)。

用户文档见[自定义数据](../bandoc/zh-CN/guide/custom_data.md)和[因子指南](../bandoc/zh-CN/guide/factor.md)。


## 统一读写与处理

独立序列使用 NewSeriesInfo + NewSeriesStore(NewSeriesRepo(storage))，Bind(info,target) 可复用定义与标的，再 Write/Read/Missing/FillMissing。已有K线扩展使用 KLineSeriesStore，更新对应已有行；GetSeriesFields/QuerySeriesFields 返回完整字段投影。旧 GetOHLCV 和 protobuf K线导出是固定字段兼容工具，不能代替任意列迁移。

运行时Values保具体类型；数据库schema会规范化float/int并编码JSON，缺键写固定列后可能成为NULL。聚合按 ExSymbol.AggRules/RegisterAggRule，first/last与数值规则有不同语义；feeder复权只调整支持字段，其他列不被丢弃。Spider/BanIO的JSON payload也需要schema/解码类型校验。

## 从proto生成go代码

以下仅生成默认K线protobuf协议，不代表任意DataSeries.Values序列化：
安装protoc:
```shell
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
```
生成：
```shell
protoc --go_out=. --go_opt=paths=source_relative kdata.proto  # 在 orm/archive 下执行
```
注意将生成后的`kdata.pb.go`中`package __`改为`package archive`，并放在`orm/archive/`
