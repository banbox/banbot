# 大型 Go 量化交易系统架构评估 Rubric

适用对象：banbot 类系统（约 33 万行 Go，回测 + 实盘、时序库存储、因子引擎、订单执行、Web UI/API）。
用途：评审架构现状、判断重构方向、给重构 PR 打分。每一项给出可检查的问题、坏味道信号，以及能测量的指标。指标是启发式阈值，用于触发人工复核，不是硬性门禁。

证据等级：A = 原始文献或官方文档；B = 权威二手资料；C = 经验法则。

---

## 0. 评分方法

- 每个维度按 0-3 分：0 = 明显问题且阻碍演进，1 = 有明显坏味道，2 = 基本合理但有局部问题，3 = 清晰、可验证、有自动化守护。
- 每个 finding 必须附：包路径或文件:行号、违反的检查项、是否可用工具验证。
- 重构建议必须同时给出"收益"与"性能/风险代价"，并满足第 3 节的性能护栏。

---

## 1. 评估维度

### 1.1 依赖方向与无环性（Clean Architecture：ADP、SDP、SAP）

来源：Martin, *Clean Architecture*（A，书籍）。

检查问题：
- 包依赖图是否无环（ADP）？`go build` 能保证包级无环，但需检查"业务层 -> 基础设施层"的反向依赖。
- 稳定的包（被大量依赖）是否少改动？不稳定的包（依赖多）是否只被少数包依赖？（SDP）
- 高层策略（回测撮合规则、风控、下单决策）是否不 import 具体的 DB 驱动、交易所 SDK、HTTP 框架？（DIP）
- 是否存在一个明确的组合根（composition root，通常是 `main` 或 `cmd/*`）负责组装具体实现？

坏味道：
- 为了绕过循环依赖而出现的"公共"大包，或互相 import 的 `models`/`types` 包。
- 业务包直接 import 数据库驱动、交易所实现、Web 框架类型。
- 同一个 `Config` 结构被 `core`、`exec`、`web`、`data` 同时读写。

指标：
- 包级 Ca（afferent，入依赖数）、Ce（efferent，出依赖数）、I = Ce/(Ca+Ce)。
- 抽象度 A = 抽象类型（接口）数 / 导出类型总数。
- 距离 D = |A + I − 1|（Martin 主序列距离，Wikipedia 给出的公式；另有文献使用 /√2 归一化，比较时需统一约定）。
- 目标：核心域包 I 偏低、A 偏高（稳定抽象）；边缘适配器包 I 偏高（可以不稳定）。核心域包 I 高且被广泛依赖，即为风险点。
- 循环依赖数 = 0（`go list` 或 `go-arch-lint` 检测）。

### 1.2 包内聚与变更边界（REP、CCP、CRP）

来源：Martin, *Agile Software Development* (2002) 及 *Clean Architecture*（A，书籍；派生定义见 B 级资料）。

- REP（复用-发布等价）：包是发布的最小单位，且语义版本与包边界对应。
- CCP（共同封闭）：一起变化的代码放在同一个包。检查方法：用 `git log --name-only` 统计同一 PR/提交中经常同时修改的包对；若两包几乎总是同时改，说明边界划错。
- CRP（共同复用）：包中的东西要一起被使用。若调用方只用其中一个函数却 import 了整个包且带入大量无关依赖，违反 CRP。

坏味道：
- 包名为 `util`、`common`、`misc`、`helper`、`base`、`types`、`interfaces`。Go Code Review Comments 明确列为反例（A）。
- 一个包内同时有 DB 访问、HTTP handler、计算逻辑、配置解析。
- 改一个因子公式需要同时动 5 个包。

指标：
- 包导出符号数（`go doc` 或 AST 统计）；过大（如 > 50 个导出符号且无子主题）需复核。
- 共改矩阵（co-change）：历史 PR 中包对共改比例 > 60% 且不在同一包，列为边界候选。

### 1.3 抽象与信息隐藏（Ousterhout：深模块、信息隐藏）

来源：Ousterhout, *A Philosophy of Software Design*（A，书籍）。

- 深模块：接口小、实现复杂。模块的"接口成本/功能收益"比高。
- 信息隐藏：DB 表结构、交易所返回格式、时间戳精度、撮合内部状态等不应泄漏到上层。
- 直通方法（pass-through）：只把参数原样转给下一层、自己没有增加语义的方法或包装层，是典型的浅模块信号。
- 接口泄漏：调用方需要知道"先调 A 再调 B 否则出错"（时序耦合）。

检查问题：
- 每个导出接口的方法数是否与其职责匹配？接口方法超过 7 个时，检查是否有多个职责。
- 调用方是否需要了解实现的内部数据结构（如直接访问 `DataSeries.Values` 的 key 命名约定）？
- 是否存在只有一个实现且没有替换需求的接口（"预设计接口"）？

指标：
- 直通函数比例（函数体仅一行调用且参数基本相同）。
- 导出接口方法数分布。

### 1.4 接口设计与耦合（Go 语境下的 ISP/DIP，见第 2 节）

- 接口的粒度：函数参数应接受能满足其需要的最窄接口（如 `io.Writer` 而非 `*os.File`）。
- 接口归属：接口应由使用方（消费者）定义，而不是实现方导出一个大接口。
- 是否存在"为 mock 而定义的接口"并且只有测试在用？应改为测试真实的公开 API，或用小型 fake。

### 1.5 复杂度与可读性

来源：Ousterhout（复杂度定义）、McCabe 圈复杂度（A）、Cognitive Complexity（SonarSource，B）。

启发式阈值（Go 项目常见的起始值，可按团队调整）：
- 函数长度：> 80 行需复核；> 150 行几乎一定要拆。
- 圈复杂度（gocyclo）：> 15 需复核。
- 认知复杂度（gocognit）：> 20 需复核。
- 嵌套深度 > 4 层需复核；Go 中优先用"提前返回"降嵌套。
- 文件长度：> 800 行需复核（可能承担多个职责）。
- 参数个数 > 5 时，考虑引入配置/选项结构体。

### 1.6 重复与抽象时机

- 重复代码（dupl 工具，阈值可设 100 token）：同一业务规则在两处复制时，检查是否属于同一概念。
- 注意：过早抽象比少量重复更有害（Ousterhout；Go 谚语 "A little copying is better than a little dependency"，A）。只有出现第三次相同变化时，才值得抽取。

### 1.7 并发与状态所有权

来源：Martin Thompson, *Single Writer Principle*（B，博客 2011）；LMAX 架构 / Disruptor（A/B，Fowler 文章）。

- 每一份可变状态是否有唯一写者？订单状态、持仓、资金、K 线缓存是否都由一个 goroutine 或一个串行化的 actor 写入？
- 读写是否通过消息/通道传递，而不是多个 goroutine 共享互斥锁？（Go 谚语："Don't communicate by sharing memory, share memory by communicating."）
- goroutine 生命周期是否可追踪？每个 `go` 语句是否有明确的退出条件和 `context` 取消？
- 锁的粒度与持有时间：是否在持锁时做 IO、网络请求或 DB 写入？
- 全局可变状态（包级变量、单例）是否被用于跨模式（回测/实盘）切换？参考本仓库近期提交 "drop process-wide run mode flags and the global clock"，这类改动应被视为正向信号，需用测试守护。

指标：
- 包级可变变量数量（`var` 声明，非常量）；越少越好，关键路径上应为 0。
- `sync.Mutex` 持有区域内的调用数（人工抽样）。
- race detector（`go test -race`）在关键包上通过率。

### 1.8 数据模型与多源一致性（项目特定，依据 AGENTS.md）

- 任意时序数据：`orm.DataSeries.Values map[string]any` 是统一运行时模型。检查聚合、复权、序列化、DataHub、feeder、回测与实盘回调是否都保留自定义字段及其类型/NULL 语义。
- 禁止以"性能"为由引入 typed OHLCV 快速路径替代 `Values`；该规则在项目规约中已明确。评审时若看到这类提案，应判定为违反规约，而不是性能收益。
- 交易所差异必须封装在 banexg 内，banbot 中不得出现针对特定交易所的分支（项目规约）。检查方式：`grep -rn` 交易所名称字符串在 banbot 中的出现位置。
- 时序存储双后端（TimescaleDB、QuestDB）同等重要：任何存储层改动应同时检查两个后端的行为对齐。
- QuestDB WAL 表是"写后读"异步模型，读取前必须等待可见性，不能依赖即时读取（项目规约）。这是架构层面的时序约束，应在评审中作为专项检查项。

### 1.9 可靠性、安全与可维护性（ISO/IEC 25010）

来源：ISO/IEC 25010:2023（A，标准编号 78176，正文未直接核实；子特性以 2011 版子特性为参考，需对照标准原文）。

ISO/IEC 25010 产品质量模型（2023 版）包含 9 个特性：功能适用性、性能效率、兼容性、交互能力、可靠性、安全性、维护性、灵活性、安全（safety）。2011 版有 8 个特性，"交互能力"和"灵活性"分别替代了"易用性"和"可移植性"（B，Sonar 摘要）。

与本项目相关的映射：

| ISO 25010 特性 | 本系统关注点 | 典型可检查项 |
|---|---|---|
| 性能效率 | 回测吞吐、实盘下单延迟 | 基准测试、分配次数、p99 延迟 |
| 可靠性 | 订单状态一致、断线恢复 | 故障注入测试、幂等性、重放 |
| 安全性 | API 密钥、权限、Web 鉴权 | 密钥不入日志、权限最小化 |
| 维护性 | 模块化、可分析、可修改、可测试 | 第 1 节各项指标 |
| 兼容性 | DB 双后端、交易所接口 | 双后端契约测试 |
| 灵活性 | 新增数据类型/因子/交易所 | 新增一个字段或一个交易所的改动范围 |

---

## 2. Go 专项检查

来源：Go Code Review Comments（A，go.dev/wiki/CodeReviewComments）、Go Proverbs（A，go-proverbs.github.io）、Effective Go（A）、Dave Cheney, "SOLID Go Design"（A/B，2016）。

接口：
- 接口定义在使用方包中，而非实现方。（Code Review Comments 原文："belong in the package that uses values of the interface type"）
- 实现方返回具体类型（struct 或指针），由使用方在需要时定义接口。
- 不要"预先"定义接口，等到第二个实现或真实替换需求出现再定义。（Code Review Comments）
- "accept interfaces, return structs"是社区流行说法，Cheney 的文章中有提及；它不是 Code Review Comments 的原文，引用时要注明出处。
- 接口越大抽象越弱："The bigger the interface, the weaker the abstraction."（Go Proverbs）
- 单方法接口是惯用模式（Cheney 文章）。

包与命名：
- 禁止无意义包名：`util`、`common`、`misc`、`api`、`types`、`interfaces`（Code Review Comments）。Cheney 也指出 `common`、`utils`、`server` 这类包承担无关职责。
- 不要在标识符中重复包名：包 `chubby` 中用 `File` 而非 `ChubbyFile`。
- 导出符号的注释以名字开头；包注释放在 `doc.go` 或首个文件中。
- MixedCaps，禁止下划线；首字母缩略词保持一致（`ServeHTTP`、`ID`）。

错误处理：
- 禁止用 `_` 丢弃错误（Code Review Comments）。
- 错误字符串不首字母大写、不以标点结尾。
- 正常路径保持最小缩进，先处理错误（"handle errors first"）。
- 错误应携带上下文（`fmt.Errorf("...: %w", err)`），便于在交易链路中定位。
- 对订单、资金相关错误，检查是否区分"可重试"与"不可重试"。

Context 与并发：
- `context.Context` 作为第一个参数，不存入 struct 字段（Code Review Comments）。
- 优先同步函数；让调用方决定是否起 goroutine（Code Review Comments："Synchronous functions keep goroutine lifetimes localized"）。
- "Channels orchestrate; mutexes serialize."（Go Proverbs）

类型与零值：
- "Make the zero value useful."（Go Proverbs）
- `interface{}` / `any` 的使用需要有理由：Go Proverbs "interface{} says nothing"。注意：本项目 `DataSeries.Values map[string]any` 是规约要求的设计，不在此扣分；但新增的 `any` 应有类型边界说明。
- "Clear is better than clever."；"Reflection is never clear."（Go Proverbs）。反射与 `reflect` 调用应限制在序列化、配置边界。

包结构与依赖：
- Cheney 原文："Keep the import graph acyclic and wide rather than tall."，并把具体实现选择推到 `main` 或顶层 handler。
- 检查 `internal/` 目录：是否用它封住不希望对外的实现包。

---

## 3. 性能护栏（用于延迟敏感路径的重构）

适用于：订单执行、行情分发（feeder）、K 线聚合、因子在线计算、回测主循环。

来源：Fowler, "Principles of Mechanical Sympathy"（A，martinfowler.com）；Martin Thompson 单写者原则（B）；LMAX 架构（A/B）。

### 3.1 重构前必须建立的基线
- 为待改路径写 `Benchmark`，并记录 `ns/op`、`B/op`、`allocs/op`（`go test -bench . -benchmem`）。
- 实盘路径额外记录 p50/p99 延迟，以及在模拟行情下的吞吐。
- 无基线的性能声称不予采纳。

### 3.2 分配与逃逸
- 用 `go build -gcflags=-m` 检查热路径上的逃逸；新增的堆分配需要理由。
- 热路径上避免每次构造 `map[string]any`、临时切片和闭包；对象池（`sync.Pool`）需有基准证明收益。
- 注意：规约要求保留 `DataSeries.Values map[string]any`，因此优化应聚焦于减少分配次数、复用缓冲区、避免重复装箱，而不是删除 `Values`。

### 3.3 接口调用与动态分派
- 接口方法调用在热路径上有间接调用成本，并阻止内联。热循环内的接口调用应当被审视：是否可以在循环外确定具体类型，或使用泛型消除分派。
- 泛型可以替代部分接口，但要注意 Go 泛型的实例化成本与可读性，需基准验证。
- 不要为了"解耦"在每个微小函数前加接口，这会增加热路径成本。

### 3.4 锁竞争与伪共享
- 热点状态优先采用单写者模型（单 goroutine 拥有状态，其他方通过通道投递请求）。
- 若必须用锁，缩小临界区，避免持锁时做 IO；考虑读写锁只在读远多于写时使用，并用基准验证（读写锁在竞争下可能更慢）。
- 多个 goroutine 频繁写入同一 cache line 上的不同变量时，考虑 padding（Fowler 文章：伪共享导致延迟随线程数近线性上升）。
- 批处理："自然批处理"（开始于数据可用，结束于批满或队列空）优于固定超时或按大小阻塞（Fowler 文章，作者给出的例子中约快一倍，属于特定场景结果）。

### 3.5 重构纪律
- 每次只改一条路径；行为等价测试先行（同一输入，回测结果逐笔一致）。
- 回测与实盘必须共享核心逻辑时，优先在共享层重构，并用同一组回归用例覆盖两侧。
- 不得以性能为由绕过 `DataSeries.Values` 或引入交易所特定分支（见 1.8）。
- 对 QuestDB 可见性或表替换相关的修改，必须附带超时/轮询路径或删除前验证路径的专项回归测试（项目规约）。
- 性能回退阈值：关键路径 `ns/op` 或 `allocs/op` 恶化超过 5% 需说明理由并附基准对比。

---

## 4. 可测量指标汇总（工具建议，需在项目中落地）

| 指标 | 计算方式 | 启发式阈值 | 工具建议 |
|---|---|---|---|
| 包循环依赖 | 包 import 图 | 0 | `go list -json`、`go-arch-lint` |
| 包 Ca/Ce/I | 依赖图统计 | 见 1.1 | 自写脚本基于 `go list -json` |
| 抽象度 A、距离 D | 接口数/导出类型数 | D 尽量小，核心域优先 | 自写脚本 |
| 函数圈复杂度 | AST | > 15 复核 | `gocyclo` |
| 认知复杂度 | AST | > 20 复核 | `gocognit` |
| 函数长度 | AST | > 80 行复核 | `revive`（函数长度规则）或自写 |
| 重复代码 | token 比对 | 100 token 复核 | `dupl` |
| 热路径分配 | 基准 | 不得恶化 > 5% | `go test -bench -benchmem`、`pprof` |
| 数据竞争 | 运行时检测 | 0 | `go test -race` |
| 直通函数比例 | AST | 人工抽样 | 自写脚本 |
| 共改包对 | git 历史 | > 60% 且跨包 | `git log --name-only` |

注：阈值为起始值。在首次全量扫描后，应以团队实际分布的 P75 或 P90 作为本项目阈值，而不是盲目采用上表。

---

## 5. 评审清单（快速版）

1. 包依赖图是否无环？核心域包是否不依赖基础设施？
2. 是否存在 util/common/misc 类包？它们分别承担什么职责？
3. 每个接口是否由使用方定义？是否有只有一个实现且无替换需求的接口？
4. 是否存在直通包装层？它是否增加了语义？
5. 可变状态的唯一写者是谁？锁是否持有时间过长？
6. goroutine 的退出条件是否清楚？
7. 热路径有没有基准？改动是否有 benchmark 对比？
8. 是否违反项目规约（banbot 中的交易所特定分支、typed OHLCV 快速路径、QuestDB 可见性、双后端对齐）？
9. 文档是否随代码改动同步（项目规约：`doc/project/`）？
10. 是否有自动化守护（架构测试、lint 规则）防止退化？

---

## 6. 源列表

A 级（原始或官方）：
- Robert C. Martin, *Clean Architecture*（书籍，ADP/SDP/SAP、组件原则、主组件）。无在线 URL，以书籍为准。
- Robert C. Martin, *Agile Software Development: Principles, Patterns, and Practices*（2002，包度量与 REP/CCP/CRP 原始出处）。无在线 URL。
- John Ousterhout, *A Philosophy of Software Design*（书籍，深模块、信息隐藏、直通方法）。无在线 URL。
- Mark Richards, Neal Ford, *Fundamentals of Software Architecture*（书籍，架构特性、适应度函数、连接性）。无在线 URL。
- Neal Ford et al., *Building Evolutionary Architectures*（2nd ed., 2022）。https://www.oreilly.com/library/view/building-evolutionary-architectures/9781492097532/ch04.html （搜索结果可见章节，正文未完整核实）
- Go Code Review Comments。https://go.dev/wiki/CodeReviewComments （已抓取核实：包名、接口位置、错误处理、context、同步函数）
- Go Proverbs。https://go-proverbs.github.io/ （已抓取核实）
- Effective Go。https://go.dev/doc/effective_go
- Dave Cheney, "SOLID Go Design"（2016-08-20）。https://dave.cheney.net/2016/08/20/solid-go-design （已抓取核实）
- Martin Fowler, "Principles of Mechanical Sympathy"。https://martinfowler.com/articles/mechanical-sympathy-principles.html （已抓取核实）
- LMAX Disruptor 文档与论文（单写者、缓存行填充）。https://lmax-exchange.github.io/disruptor/ （未直接抓取，仅作指向）
- ISO/IEC 25010:2023。https://www.iso.org/standard/78176.html （标准正文未核实）

B 级（权威二手）：
- Martin Thompson, "Single Writer Principle"（2011）。https://mechanical-sympathy.blogspot.com/2011/09/single-writer-principle.html
- Sonar, "ISO/IEC 25010 explained"。https://www.sonarsource.com/resources/library/iso-iec-25010-explained/
- Wikipedia, "Software package metrics"（I、A、D 公式）。https://en.wikipedia.org/wiki/Software_package_metrics （公式各来源存在归一化差异，已在正文标注）
- Wikipedia, "Connascent software components"。https://en.wikipedia.org/wiki/Connascent_software_components
- Carl Cepeda, "What 'accept interfaces, return structs' means in Go"。https://cep.dev/posts/what-accept-interfaces-return-structs-means-in-go/

未核实项（需在使用前核对原文）：
- Richards & Ford 书中"连接性"与"适应度函数"的具体章节对应关系（搜索未能直接确认 Richards 与 connascence 的关联，仅确认 Ford 与适应度函数）。
- ISO/IEC 25010:2023 维护性的子特性列表（2011 版为模块化、可复用性、可分析性、可修改性、可测试性；2023 版是否一致需对照标准）。
- "accept interfaces, return structs" 的原始出处：未在 Code Review Comments 原文中找到，应注明为社区惯用语。
