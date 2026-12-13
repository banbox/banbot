# BanIO 数据通信

BanIO 是 pkg/banio/banio.go 中的 TCP 服务器/客户端通信层，支持消息读写、订阅广播、请求结果等待、断线重连、压缩及可选加密。ServerIO 管理连接，ClientIO 嵌入 BanConn；创建资源的 owner 负责停止与等待退出。

## 消息和序列化

```go
type IOMsg struct {
    Action string
    Data any
    NoEncrypt bool
    NoCompress bool
}
type IOMsgRaw struct {
    Action string
    Data []byte
    NoEncrypt bool
    NoCompress bool
}
```

`WriteMsg` 将普通 payload 经 JSON 编码；字符串/字节数据直接使用其内容，之后压缩并按设置加密。外层 IOMsgRaw 使用 gob 封装。接收者拿到解码后的 payload 字节，再按 Action 解析对应 schema。此机制不是任意 Go 对象的深复制协议，JSON map 不自动保留整数宽度、指针或自定义 Go 类型；需要具体类型时由 schema 和解码校验保证。NULL 与缺键不能隐式转换为零。

## 线协议（wire plane）

Spider 与机器人之间的行情流不走 JSON payload，而是 `Action == "wire"` 的带类型二进制消息，由读循环**内联**处理（不为每条消息起 goroutine），帧的送达顺序即发送顺序。payload 首字节是消息类型：

| 类型 | 方向 | 内容 |
| --- | --- | --- |
| `H` hello | 客户端→服务端 | `version u16`（`WireVersion`，当前 1） |
| `A` ack | 服务端→客户端 | 同一版本号 |
| `E` error | 服务端→客户端 | `code u8` + 文本；版本不符时服务端回复后关闭连接 |
| `S` / `U` | 客户端→服务端 | 订阅/取消的 topic 列表，每个 `{kind u8, venue, market, symbol}` |
| `T` topics | 服务端→客户端 | 对 `S` 的应答：market 表 `{id u16, venue, market}` 与 topic 表 `{id u32, kind u8, market id, symbol}` |
| `D` fields | 服务端→客户端 | 追加式字段名表 `{from, names...}`；任何帧引用新字段 id 之前先送到 |
| `F` frame | 服务端→客户端 | 24 字节定长帧头 + 按 kind 的 body |

帧头（小端）：`type 'F' | kind u8 | flags u16 | market u16 | reserved u16 | topic u32 | sid i32 | tfSecs u32 | interval u32`。topic id 由服务端对 `(kind, venue, market, symbol)` 驻留得到，订阅时一次协商，之后每帧只带整数 id，不再拼接/切分字符串 Action。

握手与版本：客户端每次（重）连接先发 `H`，并清空上一连接的 topic/字段表，再重放订阅。服务端版本不符回复 `E`（文本含双方版本与“spider 与机器人需同时升级”）并断开；未发 hello 就订阅/`watch_pairs` 的旧客户端同样被拒并给出原因；客户端发 hello 后 10 秒未收到 ack（对端是旧版 spider）则报错日志。两端必须同版本部署。

发送端：每个连接一个有界发送队列（4096）与一个写 goroutine，保证同一连接的帧保序；队列满时丢弃新帧并计数、限频告警（`BanConn.WireDrops`），机器人靠缺口检测从数据库补齐。小于 1 KiB 的线消息不压缩（`IOMsg.NoCompress`），仍按连接加密。

### Values 类型编码

`DataSeries.Values map[string]any` 的每个单元带类型标记，int/float/NULL 精确保留：

| 标记 | Go 类型 | 说明 |
| --- | --- | --- |
| null | `nil` | NULL（含 typed nil 的 slice/map/指针）；键保留，不变成零值 |
| int | 所有有符号整数 → `int64` | zigzag varint，2^53 以上精确 |
| uint | 所有无符号整数 → `uint64` | varint |
| float | `float32/float64` → `float64` | 8 字节 IEEE 位，NaN、±Inf、-0 原样保留 |
| string / bool / bytes | `string` / `bool` / `[]byte` | |
| list / map | `[]any` / `map[string]any` | 元素递归带类型，深度上限 32 |
| json | 其它类型（结构体、有类型 slice/map） | 以 JSON 发送，接收端为通用 JSON（数字为 float64）；仅此兜底有损 |

DataSeries 编码：批内首行的 `Source/TimeFrame/Sid` 为默认值，行内仅在不同时写出；`TimeMS`/`EndMS-TimeMS` 为 varint；Values 写为 `(字段 id, 值)`。运行时字段 `Ins`/`Adj` 不上线，接收端挂接自己目录中的品种。解码对截断/损坏的帧返回错误，计数按剩余字节数限界。

行情流 kind：`ohlcv`（入库后的已收盘源 bar）、`uohlcv`（未收盘 bar 的更新）、`price`（symbol→价格）、`trade`、`depth`；成交与深度也是定长数值编码（成交的 Fee/Info 为可选 JSON 块）。编解码见 `data/spider/wire.go`，帧与握手见 `pkg/banio/wire.go`、`pkg/banio/wire_codec.go`。

## BanConn

| 方法 | 用途 |
| --- | --- |
| `WriteMsg(*IOMsg)` / `Write(*IOMsgRaw)` | 编码/发送消息 |
| `ReadMsg()` | 接收 IOMsgRaw |
| `SetData/GetData/PopData/DeleteData` | 连接本地标签/订阅状态 |
| `SetAesKey/GetAesKey` | 加密配置 |
| `SetWait/GetWaitChan/CloseWaitChan` | 请求等待通道 |
| `SendWaitRes` | 发送请求结果 |
| `WaitResult(ctx,key,timeout)` | 可取消的等待，返回 `([]byte,*errs.Error)` |
| `GetRemote/GetRemoteHost/IsClosed` | 连接信息 |
| `RunForever` | 消息循环 |
| `SetContext/Stop/Join/Close` | 具体 BanConn 生命周期 |

`Listens map[string]ConnCB` 保存消息回调，DoConnect/ReInitConn 处理重连。共享标签与连接列表应通过方法访问，不直接并发修改 map。Stop 封闭输入并取消循环，owner 在回调外 Join 等待生产者和已接纳 handler；不要让 handler 等待自己退出。

客户端改变服务器订阅标签：

```go
err := conn.WriteMsg(&banio.IOMsg{Action: "subscribe", Data: []string{"key1"}})
if err != nil { return err }
err = conn.WriteMsg(&banio.IOMsg{Action: "unsubscribe", Data: []string{"key1"}})
```

该片段嵌入已有 `conn banio.IBanConn`、返回 `*errs.Error` 的函数。服务端 Broadcast 对已订阅 msg.Action 的连接推送。行情流改用上节的 topic 订阅（`TopicsMsg`）与 `ServerIO.BroadcastFrame`，不经过字符串标签。

## ClientIO

```go
NewClientIOWithContext(ctx context.Context, addr, aesKey string) (*ClientIO, *errs.Error)
NewClientIOWithState(state *core.State, addr, aesKey string, contexts ...context.Context) (*ClientIO, *errs.Error)
```

显式任务使用所属 context/state；客户端没有进程级运行模式：`NewClientIOWithState` 取任务 `core.State` 的模式，`NewClientIOWithContext` 返回的客户端需自行设置 `RunMode`，非 live 时 `RunForever` 拒绝运行。GetVal(key,timeout) 和 SetVal(*KeyValExpire) 访问服务器键值缓存，不是 SeriesStore，也不提供时序/PIT 查询。

## ServerIO

客户端与服务端都由创建者持有，包内没有进程级连接，也没有进程级的网络锁；客户端的“connect fail”提示按客户端实例每 10 秒限一条（`ClientIO.dialTipMS`）。

```go
NewServerIO(addr, aesKey string) *ServerIO
```

第二个参数是 AES key，不是名称。`RunForever(intvSecs,timeoutSecs)` 开始服务；`ListenAddr` 返回实际地址。`AddConnection/RemoveConnection/ConnectionsSnapshot` 管理连接快照，`WrapConn` 包装 socket，`InitConn` 设置 Action 回调。`SetVal/GetVal` 管理可过期键值；`Broadcast` 发送订阅消息。停止服务调用 Stop，再由 owner Join 等待退出。

## 请求结果等待

调用方 SetWait 分配 request key，发送含该 key 的业务消息，再用 `WaitResult(ctx,key,timeout)` 等待。对端通过 SendWaitRes 回传；取消、超时和连接关闭必须处理错误并清理等待状态。BanIO 只提供通信机制，稳定业务 ID、幂等和策略执行证据属于上层执行领域。
