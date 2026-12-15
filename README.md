# Dot Direct Gateway

Dot Direct Gateway 是一个本地 Python 网关，将兼容 OpenAI 协议的客户端请求转发到已登录账号的 ChatGPT Dot 对话。它提供文本对话、图片输入、客户端工具调用和原生生图适配，可用于连接 Codex、经协议转换的 Claude Code，以及自定义脚本。

真实模式依赖 Dot 的非公开接口及本机 Codex app-server 登录状态，属于实验性集成。上游接口变化可能影响兼容性。

## 快速开始

在项目根目录打开 PowerShell，按用途选择启动方式。两种模式的客户端模型名都是 `dot`。

| 用途 | 操作 | 默认 Base URL |
|---|---|---|
| 不登录账号，验证本地接口 | 按[模拟模式](#模拟模式)启动并发送测试请求 | `http://127.0.0.1:8788/v1` |
| 首次连接 Dot | 按 [Windows 真实模式](#windows-真实模式)完成登录、密钥配置和房间核验 | `http://127.0.0.1:8789/v1` |
| 已完成配置，日常使用 Codex | 运行 `.\Start-Gateway.cmd`，看到 `Live gateway ready` 后运行 `.\Start-Codex-Dot.cmd` | `http://127.0.0.1:8789/v1` |

真实网关在后台运行。若网关已经启动，直接运行客户端即可。随附的 Codex 启动器固定检查端口 `8789`，使用自定义端口时需同步调整启动器和 `codex-client/config.toml` 中的地址。

## 工作方式

```text
Codex / Claude Code（经转换）/ 自定义客户端
                    ↓
       本地 HTTP 网关（127.0.0.1）
                    ↓
             已验证的 Dot 对话
                    ↓
       原生工作 agent / 目标审查 agent
```

网关负责协议转换、请求关联、会话映射和结果校验。客户端工具调用由客户端执行，再把结果传回网关；客户端保留自己的权限控制。目标审查默认作为后台建议，不承担工具执行审批。

## 主要功能

- **协议适配**：Chat Completions、Responses、模型发现和请求状态查询。
- **会话续接**：按客户端会话绑定原生工作与审查实例，使用 SQLite 保存映射和增量历史；编辑或分支历史按隔离规则处理。
- **工具调用**：适配声明的 function、custom 和 namespace 工具，校验工具名称、参数与当前轮次标识。Responses 支持合并顶层 `tools` 与输入中的 `additional_tools`，相同定义去重，同名冲突在发送前拒绝。大目录优先展开当前历史中最近使用且仍有声明的工具，最多额外展开 3 个。
- **图片输入**：支持内联 PNG、JPEG、WebP 和 GIF，上传为原生附件；不下载外部图片网址。
- **原生生图**：提供 Images 接口及 Responses 的显式 image_generation 路径，返回可核验的文件回执。
- **结构化输出**：成功入库前解包非执行性父级封装，检查 JSON 对象、常见 Schema 类型、必填项和额外字段。调用方仍需完整校验 JSON Schema。
- **持久化恢复**：保存请求状态与幂等记录，投递结果不明时核验原回执，避免自动重复发送业务请求。
- **SSE 兼容**：上游完整结果返回后，转换为客户端所需的 SSE 事件。
- **房间实时通知**：真实模式下，WebSocket 新消息通知会提前唤醒历史查询，保留 2 秒轮询兜底。收到通知后仍核对发送回执、房间成员、关联标记和回复关系。

## 接口

所有接口均需本地 Bearer 密钥，服务只监听 IPv4 回环地址。

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/v1/models` | 返回兼容模型 `dot` |
| POST | `/v1/chat/completions` | 文本、图片输入与客户端工具调用 |
| POST | `/v1/responses` | Responses 输入输出、工具调用、JSON 格式提示与显式生图 |
| POST | `/v1/images/generations` | 原生图片生成 |
| GET | `/v1/requests/REQUEST_ID` | 查询请求状态，不返回对话正文 |
| GET | `/v1/diagnostics` | 查看当前服务的房间监听状态、时间预算、并发设置和最近 50 次本地 POST 诊断 |
| GET | `/v1/async/status` | 查看同步模式或异步任务概览 |

模型名称 `dot` 是客户端兼容标识。Windows 启动脚本和 `direct.py --session-agents` 均默认为新建的原生工作与审查实例选择 `gpt-6.3-astra`，并要求模型确认回执匹配。如需使用旧模型，启动时可指定 `-NativeModel gpt-6.2-astra`（Python 参数为 `--native-model gpt-6.2-astra`）。不同模型默认使用独立映射库，切换模型时保留原有记录，不复用其他模型的实例。

## 环境要求

- Python 3.11。基础轮询模式只需标准库，实时通知另需 `requirements-live.txt` 中的 `websockets`。
- Windows PowerShell：用于随附的启动脚本和 DPAPI 本地密钥管理。
- 真实模式需要本机原生 Codex 可执行文件、由账号本人登录的独立配置目录，以及已核验的 Dot 房间标识。

Python 主入口也提供模拟模式，便于在不连接真实账号的情况下检查本地接口。

使用实时通知时，在项目根目录准备独立环境。已有 `.venv` 可跳过第一条命令。

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-live.txt
```

`Start-Gateway.ps1` 优先使用项目的 `.venv\Scripts\python.exe`，找不到时使用系统的 Python 3.11。启动时不自动安装包。缺少可选依赖时保留轮询。使用 `.\Start-Gateway.ps1 -NoRoomPush` 或给 `direct.py` 传入 `--no-room-push` 可以关闭监听。

## 模拟模式

以下命令只需要 Python 3.11 标准库。在同一个 PowerShell 窗口中生成临时密钥、启动后台任务并发送请求。模拟服务使用独立的 `mock.sqlite3`，可与真实网关同时运行。

```powershell
$mockKey = py -3.11 -c 'import secrets; print(secrets.token_urlsafe(32))'
$mock = Start-Job -ArgumentList $PWD.Path, $mockKey -ScriptBlock {
    param($root, $key)
    Set-Location -LiteralPath $root
    $env:DOT_GATEWAY_KEY = $key
    py -3.11 direct.py --port 8788 --state-db mock.sqlite3
}
Receive-Job $mock -Keep
```

如果还没有输出，稍后再次运行 `Receive-Job $mock -Keep`。看到 `http://127.0.0.1:8788/v1 (mock)` 后发送请求。若端口已占用，请同时修改启动命令和请求地址中的端口。

```powershell
$headers = @{
    Authorization = 'Bearer ' + $mockKey
    'Idempotency-Key' = [guid]::NewGuid().ToString('N')
}
$body = @{
    model = 'dot'
    messages = @(@{ role = 'user'; content = 'Hello' })
} | ConvertTo-Json -Depth 8
$reply = Invoke-RestMethod 'http://127.0.0.1:8788/v1/chat/completions' `
    -Method Post -Headers $headers -ContentType 'application/json' -Body $body
$reply.choices[0].message.content
```

回复应以“模拟回复”开头并包含 `Hello`。测试结束后停止后台任务并清理临时变量。

```powershell
Stop-Job $mock
Remove-Job $mock
Remove-Variable mock, mockKey, headers
```

## Windows 真实模式

以下路径和房间标识均为示例，需在本机替换。登录信息、密钥和房间配置保存在仓库外的用户状态目录。

1. 准备独立配置目录，填写实际 Codex 原生可执行文件路径，并由账号本人完成官方登录：

   ```powershell
   $state = Join-Path $HOME 'dot-direct-gateway-v02'
   $profilePath = Join-Path $state 'codex-profile'
   New-Item -ItemType Directory -Force -Path $profilePath | Out-Null
   $codexExe = 'C:\path\to\codex.exe'
   $codexExe | Set-Content (Join-Path $state 'codex-exe.txt') -Encoding UTF8
   $env:CODEX_HOME = $profilePath
   & $codexExe login
   Remove-Item Env:CODEX_HOME
   ```

2. 创建本地网关密钥。已有密钥时保留原文件：

   ```powershell
   $keyFile = Join-Path $state 'local-key.dpapi'
   if (!(Test-Path -LiteralPath $keyFile)) {
       $localKey = py -3.11 -c 'import secrets; print(secrets.token_urlsafe(32))'
       if ($LASTEXITCODE) { throw 'Python 3.11 is required.' }
       $localKey | ConvertTo-SecureString -AsPlainText -Force | ConvertFrom-SecureString |
           Set-Content -LiteralPath $keyFile -Encoding UTF8
       $localKey = $null
   }
   ```

3. 只读检查目标房间，不发送聊天消息：

   ```powershell
   py -3.11 direct.py --live --inspect-room --codex $codexExe --profile $profilePath
   ```

4. 核对检查结果，将房间标识保存在本机状态目录，再启动：

   ```powershell
   'VERIFIED_ROOM_ID' | Set-Content (Join-Path $state 'expected-room.txt') -Encoding UTF8
   .\Start-Gateway.ps1
   ```

   也可通过 `-ExpectedRoom VERIFIED_ROOM_ID` 显式传入。`Connect-Dot.cmd` 会重新执行官方登录后启动；`Start-Gateway.cmd` 使用现有登录状态启动。

`Start-Gateway.ps1` 默认在 `http://127.0.0.1:8789/v1` 启用原生会话和同步派发。最多同时执行 3 个独立会话，同一会话按进入队列的顺序执行。并行任务请使用不同的 `X-Dot-Session-ID`，同一对话续聊时保持 ID 不变。可通过 `-SessionConcurrency 1` 恢复单路运行。

启动脚本默认允许排队 90 秒（可用 `-QueueWait` 调整），拿到执行名额后再计算 300 秒文本请求预算。默认并发下，执行中和排队中的请求合计最多 6 个。排队超时返回 `409 dot_busy`，队列已满返回 `429 queue_full`，两种情况下请求均未发往上游。某个会话等待回复超时不影响其他会话。遇到 `504 dot_timeout` 时，保留原会话、原请求内容和 `Idempotency-Key`，可用相同请求查询迟到的回复。网关会根据已保存的发送回执恢复，避免重复派发。上游仍可能限流、排队或超时。

直接运行 Python 时，`--session-concurrency` 默认 1，`--timeout` 默认 75 秒，`--queue-wait` 默认 30 秒。请求头 `X-Dot-Timeout` 可设置 5–300 秒的整轮预算，单次同步上游调用仍受启动参数限制。排队时间另计，可通过 `X-Dot-Queue-Wait` 设置为 0–90 秒。随附 Codex 配置的流空闲超时为 480 秒，自动重试保持关闭。

## 客户端接入

- **Codex**：网关启动后运行 `Start-Codex-Dot.cmd`，或使用 `Start-Codex-Dot.ps1` 传入 CLI 参数。启动器使用仓库内的独立客户端配置，动态解析模型目录路径，从本机状态目录读取密钥。
- **其他 OpenAI 兼容客户端**：Base URL 设置为 `http://127.0.0.1:8789/v1`，模型为 `dot`，API Key 使用本地网关密钥。
- **Claude Code**：需要通过支持协议转换的客户端路由工具接入 Chat Completions；网关没有直接提供 Anthropic Messages 接口。

客户端应提供稳定会话标识（如 `X-Dot-Session-ID`），续聊时保留完整且一致的历史。为同一业务请求保留相同的 `Idempotency-Key`；避免自动重试和失败切换。客户端超时需覆盖网关等待时间，原生生图的等待预算为 360 秒。

### 工具往返与长会话

随附模型目录启用并行工具能力。客户端发送 `parallel_tool_calls=true` 时，网关允许同轮返回 2–4 项独立读取。原生会话的 Chat Completions 请求如果省略该字段、工具选择为自动且同时声明 `Read`、`Glob`、`Grep`，网关也会默认开启只读批量调用。这样可兼容省略该字段的 Claude Code 转换器。显式传入 `false` 或 `null` 保持串行。Responses 和普通 Chat 请求没有此默认行为。

同轮读取支持 `Read`、`Glob`、`Grep`、`read_file`、`list_dir`、`grep_files` 和部分简单的 `exec_command` 读取。写入、有依赖关系的操作、请求提权或其他工具应逐项请求。超出范围的组合会被拒绝。网关只能按名称和参数筛选，实际调度和权限仍由客户端决定。

原生会话中，序列化后超过 24,000 字符的工具集会优先将工具说明缩短到 256 字符、参数说明缩短到 96 字符，尽量在 90,000 字符内放下工具和对话，给路由和回执预留空间。仍放不下时再精简参数说明或按需补查工具。系统指令、用户消息及本地校验所用的原始定义保留。最终控制消息仍执行 100,000 字符硬限制。

同一工作实例续接时，如果工具调用 ID、名称和参数与上轮确认的调用完全一致，长度达到 512 字符的参数在回传时改用原调用位置和 SHA-256 摘要关联。工具结果和本地校验所用的完整历史保持不变。

随附客户端的上下文窗口设为 64,000 token，用于减少过早压缩。该值只用于客户端预算，无法据此推断上游容量。显式摘要请求仍会执行。常规输入最多 128 条消息。原生会话核对已确认的历史后，可接受最多 512 条历史消息，每次新增最多 128 条。每次发出的会话控制消息仍限制在 100,000 字符内，超限须压缩上下文。网关和客户端重新启动后加载新配置。

## 状态与恢复

### 房间通知

首次业务请求核验房间后才在后台建立监听。模拟模式、只读房间检查和已缓存回复不会新建连接。并发请求在账号、房间和成员一致时共享连接，各自查询和验证自己的回复。最后一个请求结束后监听线程退出。连接仅接受 `wss://ws.chatgpt.com` 的标准端口，不转发登录请求头，不跟随重定向。

并发等待时，网关按首行请求标记、父消息 ID 和已关联的回复 ID 定向唤醒。无法确定归属时保留各任务的 2 秒轮询。诊断中的 `room_push.targeted` 和 `unrouted` 分别统计已唤醒单个请求和未分配的通知。第一次查空后最多等 200 毫秒复查一次，同时保留更早的原定查询时间。掉线时照常轮询，重连成功后再查一次历史。发现接口拒绝访问或返回限流时，当前等待期间停止重连。监听只读取通知，不从推送正文执行工具，也不发送额外业务消息。

每次先查最新 32 条房间消息。如果页面已满且还没找到匹配回复或原发送消息，按需向前补查，单次最多查 4 页（128 条）。短时间内遇到已查过的记录会提前停止，定期复查较早的页面以捕获后续编辑。超出查询范围的旧回复仍可能无法找回。

本地诊断只读内存数据，重启后清空。启动脚本退出时会恢复原来的环境变量。在 PowerShell 中查询真实网关时，先加载本地密钥，端口按实际配置调整。

```powershell
.\Use-Local-Key.ps1
$diag = Invoke-RestMethod 'http://127.0.0.1:8789/v1/diagnostics' -Headers @{Authorization='Bearer '+$env:DOT_GATEWAY_KEY}
$diag.room_push
$diag.room_push.observations
$diag.recent | Select-Object -First 10 status, elapsed_ms, queue_ms, rounds, parallel_source, parallel_tool_calls, tool_call_count, control_chars, schema_chars, delta_chars, context_summary, checkpoint_resume, schema_lookups, protocol_repairs, replay, error_code
```

`parallel_source` 区分客户端传值（`client`）、省略后采用只读默认值（`chat_read_default`）和省略后保持串行（`omitted`）。`parallel_tool_calls` 是生效设置，实际返回数量看 `tool_call_count`。原生请求首次派发的总字符数、工具定义和消息增量分别见 `control_chars`、`schema_chars`、`delta_chars`。

`room_push.mode` 表示监听配置。可用时为 `websocket`，手动关闭为 `polling`，缺少依赖为 `unavailable`，模拟模式为 `disabled`。`subscribed` 表示当前已收到订阅确认，空闲时通常为 false。`responding` 表示近期收到 Dot 回复心跳，最多保留 10 秒，无法据此判断具体任务完成。`subscriptions`、`notifications`、`wakeups` 和 `failures` 分别累计成功订阅、消息通知、提前唤醒和连接故障次数。`last_error` 只显示失败阶段。

被动观测只使用已有推送和已匹配的历史回复。`observations.matched` 统计监听期间核对成功的回复，`with_push`、`with_update`、`with_text` 分别统计其中收到同 ID 推送、更新通知和文字快照的回复数。`grew` 和 `shrank` 表示文字长度有过增减，编辑也可能引起这类变化。`delta_field` 和 `completion_flag` 只统计已识别的字段，不能据此断言协议支持或不支持流式输出。`latest` 显示最近一次匹配的长度和计数，没有对应推送时为 null。只观测本轮匹配前收到的事件，不额外查询，不保存推送正文，诊断不包含消息 ID。

`rounds` 统计网关处理轮次，包含工具补查和协议修复，不等于上游消息数或计费用量。诊断接口不返回请求正文、对话内容、幂等键或登录信息。HTTPS 连接只在单次上游操作内复用，发送业务消息使用新连接，断线不会自动重发消息。

请求日志、发送回执和会话映射保存在本机 SQLite 数据库。相同幂等键和相同请求可以重放仍保留的结果；改变输入返回冲突。回复过期或结果不明时不会自动重新发送。

新会话按配置目录、房间、模型及客户端会话隔离。旧会话首次使用时，网关会先用原请求日志核验归属。若返回 `legacy_session_scope_unverified`，请核对原配置、房间和状态库，避免通过清库重试。结构化正文校验失败返回 HTTP 502 和 `output_invalid` 请求状态，重放同一幂等键不会再次投递。

可选异步模式使用按作用域区分的 `native-async-jobs-<摘要>.sqlite3`。旧版共享异步库保留在原处，未完成任务不会自动迁入新库。升级前应先核对原异步任务，恢复时缺少原回执会停止派发。模型确认缺失或不符时，任务标记为 `unverified`，不自动重复派发。

已有工作和审查实例续聊时，若 Dot 明确拒绝本轮输入、没有候选回复且确认未执行新客户端工具，网关核对会话、轮次、两个实例和模型后返回 HTTP 422。`native_input_rejected` 表示上游明确报告 `Invalid prompt`，`native_worker_refused` 表示具体原因未确认。两种情况均保留原会话。拒绝记录只保存关联标识、输入摘要、历史哈希和原因类别。相同输入不会自动重发，下一轮可在原有成功历史后更正输入或追加新消息。诊断中的 `refusal_cause`、`refusal_sequence`、`refusal_tool_results` 和 `refusal_audit_due` 记录拒绝类别、轮次、工具结果数量和是否到了抽查轮次。

遇到 `unknown`、`needs_owner` 或无法重放的冲突，应先核对原 Dot 对话。不要通过删除数据库来触发重试。数据库可能包含回复及错误正文，需按本地对话数据管理。

自定义端口测试应同时指定独立的 `-StateDb` 和 `-SessionsDb`，避免与正在运行的服务共享状态。

## 项目结构

| 文件 | 职责 |
|---|---|
| `direct.py` | 登录态获取、固定上游传输、房间身份验证及命令行入口 |
| `room_push.py` | 房间 WebSocket 订阅、通知过滤、等待唤醒与重连 |
| `gateway.py` | 本地 HTTP 服务、请求校验、排队和响应输出 |
| `responses_adapter.py` | Responses 与内部 Chat 格式转换 |
| `tool_bridge.py` | 客户端工具目录、调用和结果适配 |
| `dot_sessions.py` | 原生会话绑定、增量续接与回执验证 |
| `native_dispatch.py` | 可选异步派发与结果收集 |
| `media.py` / `native_image.py` | 图片输入校验及原生生图 |
| `native_context.py` | 受限的本地上下文交付 |
| `journal.py` / `outbound.py` | 请求日志与发送回执持久化 |
| `codex-client/` | 独立 Codex 客户端配置与兼容模型目录 |
| `test_*.py` | 本地自动化测试 |

根目录的 `ai_work/` 用于本地工作笔记和临时脚本，已由 `.gitignore` 忽略。启动网关和运行测试均不依赖该目录。

## 测试

```powershell
.\.venv\Scripts\python.exe -m unittest discover -v
```

测试使用模拟上游、回环 HTTP 和本机 WebSocket，覆盖协议适配、会话隔离、工具调用、图片处理、通知唤醒、状态恢复与并发控制。使用未安装可选依赖的 Python 运行时会跳过依赖该库的测试。通过本地测试不代表已验证真实账号或所有客户端版本。

## 已知限制

- 网关要求 Dot 只返回最终结果，轮询房间消息并核对回复后才开始输出 SSE。客户端开启 `stream=true` 不会提前收到首字。尚未确认房间通道是否提供可关联的正文增量和完成事件。token usage 返回 `null`。
- JSON 格式提示不等于服务端受约束解码，不保证满足任意 JSON Schema。
- Responses 不支持 `previous_response_id`、后台响应或任意托管工具；显式原生生图仅支持已实现的路径。
- 采样、推理强度、缓存及存储等兼容参数不会直接控制 Dot 的底层行为；`store=false` 不能阻止消息进入 Dot 对话。
- 上游当前没有经过验证的原生子 agent 销毁或清空记忆接口。停止网关、关闭客户端或删除映射不等于销毁上游实例。
- 网关限定本地访问，不应通过端口转发暴露到公网。真实模式会将请求发送到账号的 Dot 对话，权限或验证失败时需由账号本人处理。
