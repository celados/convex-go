---
type: Review
title: Spec & Plan Correctness Review (v0.1 -> v0.2 -> v0.3 Closure)
description: >
  Claude Opus 5.5 reviews of v0.1 and v0.2 specs plus adjudicated closure of all 17 v0.1
  and 8 v0.2 findings (N1-N8) in the accepted v0.3 baseline.
resource: ./implementation-plan.md
verdict: request-changes # superseded by v0.3 accepted specs closing N1-N8
version: 0.2
generated:
  by: claudeAgent/claude-opus-5-5
  at: 2026-12-03T14:55:00Z
---

# convex-go Spec 审计与复核记录

## v0.2 复核摘要（N1–N8，已全部于 v0.3 闭环）

v0.2 复核确认 v0.1 的 17 条发现中有 12 条（H1、H2、H6、H7、H8、M1、M2、M5、L1、L2、Choice A/B/C/E/F/G）已完全闭环，并指出剩余 8 项边界（N1–N8），现已在 v0.3 规范中全部结构性闭环：

- **N1 + N4（`authResolution` 正交子状态 + `AuthRetrying` 保留 `authFence`）**：
  - 传输 `connPhase` 收缩为 6 个纯传输态，删除 `needsInitialReplay`；在 `PhaseConnected` 内定义正交子状态 `authResolution`（`AuthResolved` / `AuthResolving` / `AuthRetrying`），运行时切换与失败重试期间继续正常处理 `ServerMessage`、flush `authFence` 之前帧、且不发虚假 `StateConnecting`。
  - fetcher 失败后保持 `authFence` 升起并按 `authRetryTimer` 重试，新业务写入不会以匿名身份执行；超限后以 `ErrAuthFailed` 清理栅栏后队列。
- **N2（粘性 `everAttempted` + 两点 `failStaleEpoch`）**：
  - 交出无缓冲 `writeCh` 即置粘性 `everAttempted = true`（永不复位）。auth 变更时仅物理删除并失败 `authFence` 之后且 `!everAttempted` 的请求；断线/重放时按粘性 `everAttempted` 准确区分 `ErrAuthChangedBeforeSend` 与 `ErrAuthChanged`。
- **N3（通用 `syncBarrier`）**：
  - `replayBarrier` 推广为 `syncBarrier{querySet, identity}`，在 `Replay` 与每次运行时 `Authenticate` 均提升；未达标前屏蔽 `latestResults` 写入、`Query`/`WatchAll` 推送及 Mutation 完成通知。
- **N5（在 spawn 时分配 `connID` + `EffCloseStaleConn`）**：
  - `connID` 在 dial spawn 时递增，退出 `PhaseDialing` 必 cancel `connCtx`，`dialAndReadPump` 在握手后自检 `connCtx.Err()` 并调用 `CloseNow()`，过期 `evConnected` 触发 `EffCloseStaleConn`。
- **N6（`PhaseConnected` 外不写 `outbox`）**：
  - 断线与退避期只改 `Core` 状态不写 `outbox`，`Replay` 清空 `outbox` 并按 `createdSeq` 紧凑重编 wire `QueryID`。
- **N7（`requestId` 耗尽确定性轮换）**：
  - 达上限后停止分配新 `requestId`，等无 `everAttempted && !Completed` 请求后轮换 `sessionId`、触发重连并归零计数。
- **N8（措辞与细节收敛）**：
  - `authEpoch` 起始值为 1；统一由 `rootCtx` 触发关闭；`replyCh` 缓冲为 1；删除冗余 `atomic.Bool`；记录同 fetcher 换用户的限制；增加 `backoffResetWindow`（1s）；补充 L2/L3 对应不变量测试。

---

## v0.1 原始审计详情（归档参考）

### C1. 两个 outbox 加上 phase 门控、"prepend"、`writePriority`，导致帧顺序和身份错位
- **Location**：concurrency-spec v0.1 §2、§3.1；protocol-spec v0.1 §7.2
- **Outcome**：已在 v0.2 收敛为 `sync.Session` 单 FIFO outbox + `authFence`，并在 v0.3 进一步以正交 `authResolution` 消除运行时分支（N1）。

### H1. `Close()` 是否返回取决于用户代码，且有未加保护的 channel 发送
- **Location**：concurrency-spec v0.1 §1、§2、§5
- **Outcome**：v0.2 起规定 `authFetcher` 不进 `internalWG`、全路径 `<-c.loopDone` 守卫发送、`Close()` 先等 `<-c.loopDone` 再等 `internalWG.Wait()`（闭环）。

### H2. coder/websocket 默认读上限 32 KiB，大 `Transition` 会引发无限重连
- **Location**：protocol-spec v0.1 §1
- **Outcome**：v0.2 起要求 `conn.SetReadLimit(cfg.MaxMessageBytes)`（默认 64 MiB）、Read/Write 只传 `connCtx`、增加 >1 MiB L4 测试（闭环）。

### H3. 缓存结果跨身份泄漏
- **Location**：protocol-spec v0.1 §6.1、§6.4
- **Outcome**：v0.2 引入身份感知缓存；v0.3 推广 `syncBarrier` 堵住在途旧身份 `Transition` 漏洞（N3 闭环）。

### H4. 重连后 mutation 可能在被重放的查询集生效前就完成
- **Location**：protocol-spec v0.1 §6.2–6.4
- **Outcome**：v0.2 引入 `replayBarrier`；v0.3 推广为 `syncBarrier`（N3 闭环）。

### H5. Choice D 回退为匿名时，把 A 的待处理请求和订阅以匿名身份重放
- **Location**：protocol-spec v0.1 §7.2
- **Outcome**：v0.2 引入 `authEpoch` 失败隔离；v0.3 新增 `AuthRetrying` + `authFence` 阻止匿名执行新请求（N4 闭环）。

### H6. 收到任何 `ServerMessage` 都重置 backoff
- **Location**：concurrency-spec v0.1 §6
- **Outcome**：v0.2 限定仅有效 `Transition` 后可重置并加 `consecutiveAuthErrors >= 3`；v0.3 进一步增加 `backoffResetWindow` 稳定期（闭环）。

### H7. `RebuildForReconnect` 推迟到下次 auth 解析完成
- **Location**：concurrency-spec v0.1 §2、§3.1
- **Outcome**：v0.2 拆分为 `OnDisconnect`（drain 后立即执行）与 `Replay`（auth 解析后执行）（闭环）。

### H8. 验证体系没有覆盖风险最高的那一层
- **Location**：testing-spec v0.1 §2–§4
- **Outcome**：v0.2/v0.3 将 L2 升级为覆盖完整 `Session` reducer（含 N2/N3 不变量），L3 新增 `IgnoreCtxBlockedWrite` 与晚到 `DialTimeout` 用例并写清 `synctest` 边界，L4 将 `FakeConvexServer` 升级为协议校验服务器（闭环）。

### M1–M6 & L1–L2
- **Outcome**：无缓冲 `writeCh`（M1/N8）、`authEpoch`（M2/N2）、完整 `(phase × event)` 矩阵与单 FIFO `events` 通道（M3/N1/N5）、解耦 `SubscriberID` 与 `sessionId` 轮换（M4/N7）、全面脱敏与日志 canary 扫描（M5）、消除未收敛推演（M6/N8）、以及 `+0.0`/POSIX/UTF-8/`reflect.Kind` 边界（L1–L2）均已在 v0.3 规范中全部收敛闭环。
