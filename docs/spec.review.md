---
type: Review
title: Spec & Plan Correctness Review (v0.1)
description: >
  Correctness and concurrency review of convex-go v0.1 specs and implementation plan by Claude Opus 5.5
  (verdict request-changes: 1 Critical, 8 High, 6 Medium, 2 Low).
resource: ./implementation-plan.md
verdict: request-changes # approve | request-changes
version: 0.1
generated:
  by: claudeAgent/claude-opus-5-5
  at: 2026-12-03T14:43:00Z
---

# convex-go Spec 审计报告：Correctness & Concurrency

**结论：request-changes。** 线协议层基本对齐上游，Choice A 已核实正确。问题集中在三处：
- auth 门控和重连重放放在"不纯"的 `loop` 里，由两个 outbox 加上按 phase 切换的规则拼成，L2 property test 覆盖不到。
- Choice D/F 会让请求或缓存结果跨身份泄漏。
- `Close()` 和读循环各有一条确定可达的卡死路径。

共 17 条：1 Critical、8 High、6 Medium、2 Low。

---

## Critical

### C1. 两个 outbox 加上 phase 门控、"prepend"、`writePriority`，导致帧顺序和身份错位
- **Location**：concurrency-spec §2 `PhaseResolvingAuth` 第 3 步、`PhaseConnected` 的 runtime `SetAuthFetcher`、§3.1；protocol-spec §7.2
- **Trigger Scenario**：
  - 前提：处于 `PhaseConnected`，`writePump` 正卡在一次慢写上。`c.outbox = [Mutation#7]`，这是用户 A 发起的、还没交给 `writePump` 的请求。此时调用方执行 `SetAuthFetcher(fB)`。
  - 按 §3.1 的写法 `c.writePriority(authNoneMsg)`，`Authenticate(None)` 会插到 #7 前面。结果 #7 以匿名身份执行。
  - 如果 `writePriority` 绕过 `core`，`identityVersion` 也不会前进。下一条 `Authenticate(baseVersion=n)` 的版本号就错了，服务端回 `AuthError`，客户端进入重连循环。
  - spec 同时给了"留在 `core.outbox`"、"`c.deferredOutbox`"、"prepend"、"priority" 四种方案，没有定论。
- **Structural Fix**：
  - 只保留一个有序队列，归 `sync.Core` 所有。`Authenticate` 只能由 `core` 在 FIFO 中的正确位置生成。
  - 门控做成纯函数，用"auth fence"表达：`core.BeginAuthResolution()` 追加 `Authenticate(None)` 并立起 fence。fence 之后的业务帧被扣住。`core.ResolveAuth(tok)` 在 fence 位置插入 `Authenticate(tok)` 并撤掉 fence。
  - `loop` 只负责把 `core.Ready()` 的帧交给 `writePump`，删除所有 priority 或 prepend 通道。
  - 再往前一步：把 `connPhase` 也做成纯 reducer `Step(state, event) -> (state, []Effect)`，L2 property test 就能覆盖全部重连和 auth 交错。

## High

### H1. `Close()` 是否返回取决于用户代码，且有未加保护的 channel 发送
- **Location**：concurrency-spec §1 `authFetcher`、`dialAndReadPump`，§2 `PhaseClosed`，§5 `Client.Close()`
- **Trigger Scenario**：
  - 用户的 `AuthFetcher` 内部调用 `c.Close()`，例如判定凭据永久失效。`Close` 会等 `wg.Wait()`，而 `wg` 里包含这个 fetcher 自己，于是永久死锁。
  - fetcher 不响应 ctx（比如阻塞在没有超时的 HTTP 调用上），`Close()` 会一直挂住。
  - `dialAndReadPump` 阻塞在 `events <- evServerMessage` 上时，`loop` 进入 `PhaseClosed` 去等 `wg`，结果互相等待。
- **Structural Fix**：
  - 用户回调所在的 goroutine 不计入 `Close` 等待的 `wg`。它们向 loop 发结果时 `select` 在 `c.loopDone` 上，`loop` 退出后结果直接丢弃。
  - 定一条硬规则：所有非 loop goroutine 向 loop 发送都必须 `select { case ev<-x: case <-c.loopDone: }`。`wg.Wait()` 只能由 `Close()` 的调用方执行，不在 `loop` 内部执行。
  - 在文档中写明：`Close()` 只保证内部 goroutine 不泄漏。

### H2. coder/websocket 默认读上限 32 KiB，大 `Transition` 会引发无限重连
- **Location**：protocol-spec §1；implementation-plan Phase 4
- **Trigger Scenario**：查询结果超过 32768 字节，`Read` 报 "read limited"，连接关闭后重连。服务端重放同一个大结果，客户端再次超限，形成活锁，且每次重连都会重置 backoff（见 H6）。
- **Structural Fix**：在 transport 层显式调用 `conn.SetReadLimit(cfg.MaxMessageBytes)`，默认值取 Convex 服务端消息上限加余量，并支持配置。L4 增加一条超过 1 MiB 的 `Transition` 用例。transport 层另要求所有 Read/Write 只使用 `connCtx`：coder/websocket 在 ctx 取消时会直接关连接，不能用单帧超时 ctx。

### H3. 缓存结果跨身份泄漏（Choice F 与 runtime `SetAuth` 叠加）
- **Location**：protocol-spec §6.1（`Subscribe` 返回 `existingCachedResult`）、§6.4 第 2 步；concurrency-spec §5 `Query`
- **Trigger Scenario**：已以用户 A 订阅 `users:me`，然后调用 `SetAuth(B)`，紧接着 `Query(ctx,"users:me")`。`QueryToken` 不含身份，`Subscribe` 命中缓存，直接返回 A 的资料。断线期间切换身份、或 Choice D 回退为匿名时，保留下来的 `latestResults` 会在 `WatchAll` 中继续展示 A 的数据。上游 Rust 也有这个问题，但不应照抄。
- **Structural Fix**：
  - `latestResults` 每项记录产生它的 `identityVersion`，即当时 `Transition.endVersion.identity`。
  - `Subscribe` 和 `Query` 只有在缓存的 identity 等于当前本地 `identityVersion`、且服务端已确认时，才返回缓存值；否则等新的 `Transition`。
  - 身份 epoch 变化时清空 `latestResults`。

### H4. 重连后 mutation 可能在被重放的查询集生效前就完成，读写一致性失效
- **Location**：protocol-spec §6.2、§6.3、§6.4 第 2/5 步；testing-spec §4.2 的线性化断言
- **Verdict**：PLAUSIBLE。取决于服务端是否会先发一个只推进 identity 或 ts、`querySet` 仍为 0 的 `Transition`。
- **Trigger Scenario**：
  1. `Mutation`（提交时间戳 T）已完成，处于等待 `Transition` 的状态，此时断线。
  2. 重连后发出 `Authenticate@0` 和 `MQS{0->1}`。
  3. 服务端先回 `{qs:0,id:0} -> {qs:0,id:1, ts>=T}`，不带任何查询结果。
  4. `remove_and_notify_completed` 让 mutation 返回，而 `latestResults` 仍是断线前的旧值。
  5. 调用方读到的是写之前的数据，`WatchAll` 的快照 ts 已 ≥ T 但内容是旧的。
- **Structural Fix**：`core` 在重放时记录 `replayBarrier = {querySet:1, identity:idv}`。`remoteVersion` 达到 barrier 之前，不完成任何 mutation，也不发布 `WatchAll` 快照。FakeConvexServer 要支持先发只含 identity 的 `Transition`，以复现这个场景。

### H5. Choice D 回退为匿名时，把 A 的待处理请求和订阅以匿名身份重放
- **Location**：protocol-spec §7.2 的 Fetcher Failure Policy；implementation-plan §3 Choice D
- **Trigger Scenario**：A 发起 `Mutation#9` 后断线；重连时 `fetcher(true)` 因认证服务短暂故障失败。按 spec 走匿名，`RebuildForReconnect(None)` 重放 #9，它在服务端以匿名执行。如果函数里有 `if (!identity) createAsGuest()` 这类分支，就会静默产生错误数据。订阅也会悄悄切换成"未登录"的结果，调用方得不到任何信号。
- **Structural Fix**：
  - 引入 `authEpoch`。只有"切换 auth 源"或"fetch 失败回退为 None"时 epoch 才加 1；同一用户刷新 token 不加。
  - 每个请求记录创建时的 epoch。`Restart` 让 epoch 与本次重放 epoch 不同、且尚未完成的请求失败，错误类型可重试，例如 `ErrAuthChanged`。
  - 新增可观察的 auth 状态（`WatchAuthState` 或 `ConnectionState` 增加 `AuthFailed`）。也可以考虑 fetch 失败时不进入 Connected，而是走 backoff 重试 fetch。

### H6. 收到任何 `ServerMessage` 都重置 backoff，过期静态 token 会引发重连风暴
- **Location**：concurrency-spec §6 Exponential Backoff `Reset()`
- **Trigger Scenario**：静态 JWT 过期。每次连接都收到 `AuthError`，它本身就是一条合法消息，于是触发 `Reset()`。客户端以约 100ms×jitter 的间隔无限重连，`Mutation` 一直挂到调用方 ctx 超时，期间没有任何 auth 错误信号。整个 Go 后端集群会一起冲击 deployment。
- **Structural Fix**：只有到达 `PhaseConnected` 且收到第一个推进了 `remoteVersion` 的 `Transition` 后才 `Reset()`；`AuthError`、`FatalError`、`Ping` 都不重置。连续 `AuthError` 计数达到阈值后，在静态源下让等待中的请求以 `ErrAuth` 失败，并通过 auth 状态通知调用方。

### H7. `RebuildForReconnect` 推迟到"下次 auth 解析完成"，失败通知迟到，远端状态复位也没有固定时机
- **Location**：concurrency-spec §2 `PhaseBackoffWait`（CRITICAL DESIGN INSIGHT 一段）、§3.1；protocol-spec §6.4
- **Trigger Scenario**：
  - deployment 宕机 10 分钟，期间 dial 一直失败。已发出的 `Action` 要等第一次成功 dial 加 auth 之后才收到 "Connection lost while action was in flight"，调用方要么一直等，要么等到 ctx 超时。上游在一次 backoff（≤15s）后就会失败。
  - 同样，`authChangedAt` 判定的失败也会延后。
  - 新连接在 Rebuild 之前到达的消息，面对的是旧的 `remoteVersion`。
- **Structural Fix**：把 `RebuildForReconnect` 拆成两个纯函数：
  - `core.OnDisconnect(sentIDs)`：drain 完成后立即执行。依次 `MarkRequestSent`，让已发出的 Action 和 auth 失效的请求失败，复位 `remoteVersion`、`remoteQuerySet` 和各版本号，并清空队列。
  - `core.Replay(authDecision)`：auth 解析完成后只生成 `[Authenticate?, MQS{0->1}, requests...]`。

### H8. 验证体系没有覆盖风险最高的那一层
- **Location**：testing-spec §2.2、§3.5、§3.6、§4.1、§4.2
- **Trigger Scenario**：
  - L2 只测 `core`。门控、`pendingFrames` 扫描、Rebuild 时机、取消逻辑都在 `loop` 里，C1、H4、H5、H7 都不会被发现。
  - L3.5 的 mock 写操作"阻塞到 `connCtx.Done()`"，只要取消 ctx 就会解除阻塞，所以 `CloseNow()` 是否真的生效根本没有被测到。
  - L4 的假服务器不校验协议不变量，也不会发只含 identity 的 `Transition`。
- **Structural Fix**：
  1. 按 C1 把 phase、门控、队列收进纯 reducer，在 L2 中对随机交错做模型检验。不变量包括：每条连接上 `Authenticate` 在业务帧之前；每个请求执行时的身份等于创建时的身份；已发出的 Action 不重放；`baseVersion` 连续。
  2. 新增一个 mock 写操作：完全忽略 ctx，只有 `CloseNow` 才能解除阻塞。
  3. FakeConvexServer 在每一帧上断言上述不变量，按 `(sessionId, requestId)` 做 mutation 去重，记录每个请求执行时的身份，并能注入只含 identity 的 `Transition`。
  4. synctest 的边界写进 spec：
     - mock 只能使用 bubble 内创建的 channel，不能用真实 socket、`net.Pipe` 或 coder/websocket。
     - `sync.Mutex` 阻塞不算"持久阻塞"。
     - bubble 外创建的 channel 或 ctx 不能在 bubble 内使用。
     - jitter 通过注入 rand 函数实现确定性。
     - 靠 `synctest.Test` 结束时的死锁检测充当泄漏检测。
  5. Chaos Hammer 使用固定 seed，失败时导出帧 trace，保证可复现。

## Medium

### M1. 取消路径在 `attempted` 上存在 TOCTOU，取消时还要从两个队列分别删除
- **Location**：concurrency-spec §5 Canceled Request Policy；implementation-plan Choice C/E；testing-spec §3.6 子场景 C
- **Trigger Scenario**：一个 Action 已交给 `writePump`，但 `writePump` 还没执行 `attempted.Store(true)`。此时 `cmdCancelWaiter` 到达，`loop` 读到 false，把请求从 `RequestManager` 删除。随后 `writePump` 写出该帧，服务端照样执行，响应被忽略。spec 说的"取消后保证不执行"不成立。
- **Structural Fix**：已交给 `writePump` 的帧一律不可撤销。`attempted` 只能在 pump 退出后读取（有 happens-before 保证）。可撤销的只有仍在 `core` 队列里的帧。`writeCh` 规定为无缓冲。

### M2. `authChangedAt` 的推进规则没定，会导致误判失败
- **Location**：concurrency-spec §3.1（`core.SetAuth(resolvedToken)`）；protocol-spec §6.4 第 5 步
- **Trigger Scenario**：
  - runtime fetch 解析完成时如果再次推进 `authChangedAt`，那么 fetch 期间被扣住的请求就成了"auth 变更之前的请求"。之后一旦断线，它们会被误判失败。
  - 断线期间先 `Mutation` 后 `SetAuth`：上游按 FIFO 用旧身份执行；Go 版则判定失败，但错误不可区分、不可重试。
- **Structural Fix**：与 H5 共用 `authEpoch`。只有切换 auth 源时 epoch 才变；同一个源解析完成不改变 epoch。从未发出过的旧 epoch 请求返回 `ErrAuthChangedBeforeSend`（可重试），与"可能已经执行"的情况分开。

### M3. 状态机还有空白转换，缺少超时，事件的 FIFO 顺序也没有约定
- **Location**：concurrency-spec §1、§2
- **Trigger Scenario**：
  - 在 `PhaseResolvingAuth`、`Dialing`、`Backoff` 期间调用 `SetAuth*` 或 `SetAuthFetcher`，spec 没有定义该怎么转换。
  - fetcher 永远不返回时，客户端会一直停在 Connecting，业务帧被无限期扣住。
  - TCP/TLS 握手卡住时，dial 没有超时。
  - `evConnected` 和 `evServerMessage` 如果走不同 channel，`select` 的随机性可能让消息先于 connected 被处理。
- **Structural Fix**：
  - 补一张完整的 (phase × event) 转换清单（按 AGENTS 约定写成平铺列表）。
  - 增加 `authFetchTimeout` 和 `dialTimeout`，超时按"连接失败"处理。
  - 规定每条连接的所有事件都走同一个 FIFO channel。

### M4. uint32 的 `requestId`、`QueryID` 在长寿命进程中会回绕
- **Location**：protocol-spec §6.1、§6.3（"NEVER reset"）
- **Trigger Scenario**：Go 后端以 1000 rps 持续运行约 50 天后，`nextRequestID` 回绕到 0。服务端按 `(sessionId, 0)` 去重，新的 mutation 被当作重复请求，直接返回旧结果，不会执行，数据就此丢失。订阅频繁增删时 `QueryID` 也会回绕，与仍在使用的查询冲突。
- **Structural Fix**：接近上限时，等在途请求清空后轮换 `sessionId` 并强制重连，然后重置计数器。用户持有的 `SubscriberID` 与线上 `QueryID` 解耦，重放时可以重新紧凑分配 ID。

### M5. 凭据脱敏还有盲区
- **Location**：AGENTS Standing Orders；protocol-spec §7.2；testing-spec §3.8
- **Trigger Scenario**：
  - fetcher 返回的 `err.Error()` 或 panic 值里可能回显 token（例如 HTTP 错误体），按"记录警告"的写法会被打进日志。
  - 已序列化的 `outboundFrame` 或 `ClientMessage` 字节被 `slog.Any` 打印。
  - canary 测试只覆盖它主动触发的那些路径。
- **Structural Fix**：fetcher 的错误和 panic 值一律不格式化，只记录错误类型和一个固定字符串。`outboundFrame` 与 `ClientMessage` 都实现脱敏的 `LogValue`、`String`。canary 测试改为对整个测试运行期间的 slog 输出做全量扫描。

### M6. spec 中仍有未收敛的 "Wait:" 推演，实现时会出现分歧
- **Location**：
  - protocol-spec §1：URL query 是否保留、`clientTs` 取值
  - protocol-spec §2.3：重复 key
  - protocol-spec §2.4：NaN 比较
  - protocol-spec §6.4：`latestResults` 是否保留
  - concurrency-spec §1：`NewClient` 的 ctx 语义
  - concurrency-spec §2：draining 期间 `connID`、`SetAuthFetcher` 的条件
  - concurrency-spec §5：`mailbox` 关闭与未读值的关系、`Close` 的返回值
  - concurrency-spec §6：backoff 何时 reset
- **Trigger Scenario**：不同实现者对同一段落会做出不同理解，而 golden 测试和性质测试都无从判定哪一种对。
- **Structural Fix**：每处都改写为单一的规范性语句。被否决的方案移到 ADR 或 Choice 小节记录理由。

## Low

### L1. 线协议细节与"对齐 Rust"的说法不符
- **Location**：protocol-spec §2.2、§2.3、§2.4、§4；testing-spec §1.1
- **Trigger Scenario / Fix**：
  - `$float` 里的 `+0.0` 在 Rust 中是被接受的：分类为 `Zero`，不属于 `Normal|Subnormal`。spec 对它拒绝，却注明"matching mod.rs:89-93"。要么按 Rust 接受，要么明确标注为有意分歧。
  - Rust 的 `PathBuf` 会把 `a//b`、末尾 `/`、中间的 `./` 归一化后接受；spec 则拒绝，同时 L1 写着"exact Rust parity"。应改为"比 Rust 更严格"。
  - 让 golden 用例做字节级比对时，需要：`SetEscapeHTML(false)`；浮点数格式与 serde/ryu 不同（`1e+21` 对 `1e21`、`1` 对 `1.0`），浮点按语义比对。
  - `String` 构造时校验 UTF-8，否则 `encoding/json` 会静默替换成 U+FFFD。
  - `Value.Equal` 对 Float64 明确规定为 `Float64bits(a)==Float64bits(b)`（等价于 `total_cmp` 相等），且禁止对 NaN 做规范化。
  - `QueryFailed.errorData` 和 `MutationResponse` 的三态语义与上游 `deserialize_some` 一致，确认无误。

### L2. Choice B（`Args` 拒绝裸 `int64`）总体可行，但边界没写清
- **Location**：protocol-spec §2.5
- **Fix**：
  - 写明底层为 `int64` 的具名类型（如 `type UserID int64`、`time.Duration`）走反射时按同一规则拒绝。
  - 补上 `uint8`、`uint16`、`uint32` 的转换规则。
  - `DecodeValue` 支持 struct，但 `Args` 拒绝 struct，这种不对称要么写进文档，要么补上 struct 编码。
  - 32 位平台上 `int` 总能精确转为浮点，没有问题。

---

## 对 Choice A–G 的结论
- **A（`acting_as`）**：已核实正确。`AuthenticationTokenJson` 以 `#[serde(flatten)]` 嵌入 `Authenticate`，内部没有 `rename_all`，`acting_as` 带 `alias="impersonating"`。顺带发现：同族 Elixir 客户端的 `lib/convex/protocol/codec.ex:235` 发送的是 `"actingAs"`。后端 flatten 模式下不会拒绝未知字段，所以模拟身份被静默丢弃，请求按无用户身份的 admin 执行。这是 Elixir 侧的 High 级 bug，建议单独修复。
- **B**：可以接受，见 L2。
- **C**：发送端标记 `attempted` 的方向是安全的（宁可误判失败也不会重复执行）。问题在于取消路径读取时机（M1）和 Rebuild 时机（H7）。
- **D**："不复用旧 token"可以，但"匿名重放旧请求"不行。见 H5、M2。
- **E**：只有未交给 `writePump` 的请求可撤销。`requestId` 出现空洞对服务端去重没有影响。见 M1。
- **F**：无条件发送 `MQS{0->1}` 是正确的。保留 `latestResults` 必须加上身份和 barrier 约束。见 H3、H4。
- **G**：`Next` 先判断 closed 再判断 hasValue 是确定性的，可以保留。不过 `Subscription.Next` 用同一个 `error` 同时返回"函数执行出错（订阅仍有效）"和"订阅已关闭"，调用方写 `if err != nil { return }` 会在暂时性的函数错误上直接退出。建议改为返回 `Result` 类型，或要求调用方用 `errors.Is(err, ErrSubscriptionClosed)` 区分。另外 `ConnectionStateWatch` 的合并会隐藏短暂的重连，建议附带一个 `connectionEpoch`。

## verdict: `request-changes`
合并前必须解决 C1、H1–H8。其中 C1 和 H8 合在一起是结构性修复：把 phase、门控、队列收进纯 reducer，再由协议校验型 FakeConvexServer 兜底验证。
