---
title: "超参数优化"
---

`bot optimize` 搜索时序 `TradeStrat` 策略通过 `pol.Def` / `pol.DefInt` 声明的参数范围。它不提供 factor 或混合策略的超参搜索；因子实验请使用不同显式参数配置分别运行[研究/回测](./factor.md)。

## 运行搜索

在开发 Web 的「优化」页选择已配置的策略、采样器和选参目标。可以沿用策略声明的范围，缩小指定参数的范围，或选 `grid` 输入各参数的离散值（每个策略组最多 256 个组合）。提交后可取消任务、筛选试验、从双参数热力图打开明细。滚动模式显示训练与测试区间、入选参数、当窗新增成交数和累计测试指标。

### 命令行

先确认策略已编译注册，配置了 `run_policy`、标的、历史时间范围和回测钱包。确保数据覆盖训练区间及预热区间，再创建输出文件的父目录：

```bash
mkdir -p /path/to/results
bot optimize --datadir /path/to/data --config experiment.yml --out /path/to/results/opt.log --opt-rounds 30 --sampler bayes --picker good3
```

`--out` 是日志文件，不是报告目录，必须提供；当前省略它仅告警并返回，不能据此认定已完成搜索。配置分层见[配置指南](./configuration.md)。

| 参数 | 含义与默认值 |
| --- | --- |
| `--opt-rounds` | 每个优化任务的轮数，默认 30；实际次数可能因采样器收敛或搜索空间而提前结束 |
| `--sampler` | `bayes`（默认）、`tpe`、`random`、`cmaes`、`ipop-cmaes`、`bipop-cmaes` |
| `--sampler-seed` | 采样器（`bayes`、`tpe`、`random`、`cmaes` 系列）的随机种子，默认 0 |
| `--picker` | 结果挑选方法，默认 `good3` |
| `--each-pairs` | 按品种分别搜索 |
| `--concur` | 同时优化的策略组数量，默认 1 |
| `--parallel` | 本进程内同时评估的试验数，默认 `min(CPU 核数, 8)`；所有策略组的试验共享这些名额。给定 `--sampler-seed` 与 `--parallel` 时结果可复现（每批试验一起提出、按顺序回告） |
| `--bt-strict` | 覆盖严格回测设置；覆盖证据要求见[回测指南](./backtest.md) |

优化命令没有 `--timerange` / `--pairs` 参数；通过 YAML 或 `--config-data` 设置训练区间和标的。`run_policy[].dirt` 为空时多空一起运行，`long` / `short` 限定方向；`any` 会分别搜索多、空、双向情况，最终可能生成多个策略条目。

## 读取与应用结果

日志包含参数、`loss`、订单数、收益、回撤及其他指标。`loss = -score`，因此较低 loss 对应较高分数。分数是该次试验的 Steady 稳健分（盈利约 0~1，亏损为负的总对数收益），并非收益百分比；它不含收益大小，请用搜索范围约束仓位大小。搜索结果的 YAML 策略片段会打印到标准输出；手工核对后，将完整 `run_policy` 列表写入独立覆盖配置，使用未参与搜索的区间执行 `bot backtest`。

顺序搜索写入 `--out` 文件；多组子进程并发时写入 `<out>.1`、`<out>.2` 等日志。试验明细写入日志同级的 `detail/` JSON；不要把搜索日志当作完整的普通回测报告。

可重新排序文件或收集目录：

```bash
bot tool collect-opt --datadir /path/to/data --config experiment.yml --in /path/to/results/opt.log
bot tool collect-opt --datadir /path/to/data --config experiment.yml --in /path/to/results --picker good3
```

每个 `<log>` 旁有结构化的 `<log>.trials.jsonl`（每次评估一行，含参数、指标、状态与详情路径），目录收集以它为准，文本日志只是可读视图；缺少该文件的日志无法收集。文件输入仅对该文本日志按损失排序并写回；目录输入递归收集以 `.log` 结尾的文件，输出所选策略 YAML。并发日志名若以 `.log.1` 等结尾，不会被目录扫描自动收集。此工具不是只读命令；保留需要归档的原日志副本。

## 挑选器与过拟合

候选按分数降序处理。`good*` 使用非负分数组；若没有非负分数，则回退到负分数组，不保证结果盈利。

| 挑选器 | 行为 |
| --- | --- |
| `score` | 选择最高分候选 |
| `good2` / `good3` / `good4` / `good5` / `good7` | 取候选序列约 20% / 30% / 40% / 50% / 70% 位置 |
| `goodAvg` | 对整个候选序列取参数平均 |
| `good0t3` / `good1t4` / `good2t5` | 对前 0–30% / 10–40% / 20–50% 区间取参数平均 |
| `good3t7` / `good0t7` / `good3t10` | 对前 30–70% / 0–70% / 30–100% 区间取参数平均 |

平均参数不一定是搜索中实际评估过的参数组，应重新回测。默认 `good3` 不是普遍最优的承诺；比较样本外收益、回撤和交易量，不要只挑训练分数最高的结果。

滚动比较使用 `bot tool test-pickers --picker score,good3,goodAvg`。默认只测 `good3`；要测试所有已注册挑选器，显式传入 `--picker ''`。具体窗口和输出见[滚动回测](./roll_btopt.md)。反复按同一留出区间挑选方法仍可能造成过拟合。
