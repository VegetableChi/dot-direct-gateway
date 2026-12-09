# Dot Direct Gateway

Dot Direct Gateway 是一个本地 Python 网关，将兼容 OpenAI 协议的客户端请求转发到已登录账号的 ChatGPT Dot 对话。它提供文本对话、图片输入、客户端工具调用和原生生图适配，可用于连接 Codex、经协议转换的 Claude Code，以及自定义脚本。

项目依赖 Dot 的非公开接口及本机 Codex app-server 登录状态，属于实验性集成；上游接口变化可能影响兼容性。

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
- **工具调用**：适配声明的 function、custom 和 namespace 工具，校验工具名称、参数与当前轮次标识。
- **图片输入**：支持内联 PNG、JPEG、WebP 和 GIF，上传为原生附件；不下载外部图片网址。
- **原生生图**：提供 Images 接口及 Responses 的显式 image_generation 路径，返回可核验的文件回执。
- **结构化输出**：支持 JSON 格式提示，校验最终正文为有效 JSON，解包符合约定的非执行性父级封装；调用方仍需校验 JSON Schema。
- **持久化恢复**：保存请求状态与幂等记录，投递结果不明时核验原回执，避免自动重复发送业务请求。
- **SSE 兼容**：上游完整结果返回后，转换为客户端所需的 SSE 事件。

## 接口

所有接口均需本地 Bearer 密钥，服务只监听 IPv4 回环地址。

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/v1/models` | 返回兼容模型 `dot` |
| POST | `/v1/chat/completions` | 文本、图片输入与客户端工具调用 |
| POST | `/v1/responses` | Responses 输入输出、工具调用、JSON 格式提示与显式生图 |
| POST | `/v1/images/generations` | 原生图片生成 |
| GET | `/v1/requests/REQUEST_ID` | 查询请求状态，不返回对话正文 |

模型名称 `dot` 是客户端兼容标识。Windows 启动脚本默认为新建的原生工作与审查实例选择 `gpt-6.2-astra`，并要求模型确认回执匹配。模型配置变化时使用独立映射库，不复用原有实例。

## 环境要求

- Python 3.11，运行及测试使用 Python 标准库。
- Windows PowerShell：用于随附的启动脚本和 DPAPI 本地密钥管理。
- 真实模式需要本机原生 Codex 可执行文件、由账号本人登录的独立配置目录，以及已核验的 Dot 房间标识。

Python 主入口也提供模拟模式，便于在不连接真实账号的情况下检查本地接口。

## 模拟模式

在 PowerShell 中生成一次性本地密钥并启动：

```powershell
$env:DOT_GATEWAY_KEY = py -3.11 -c 'import secrets; print(secrets.token_urlsafe(32))'
py -3.11 direct.py --port 8788
```

客户端使用 `http://127.0.0.1:8788/v1`、模型 `dot`，并使用相同的 `DOT_GATEWAY_KEY`。模拟模式返回测试回显，不产生真实模型回复。

请求示例（在已加载密钥的 PowerShell 中执行）：

```powershell
$headers = @{
    Authorization = 'Bearer ' + $env:DOT_GATEWAY_KEY
    'Idempotency-Key' = [guid]::NewGuid().ToString('N')
}
$body = @{
    model = 'dot'
    messages = @(@{ role = 'user'; content = 'Hello' })
} | ConvertTo-Json -Depth 8
Invoke-RestMethod 'http://127.0.0.1:8788/v1/chat/completions' `
    -Method Post -Headers $headers -ContentType 'application/json' -Body $body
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

默认服务地址为 `http://127.0.0.1:8789/v1`，启用原生会话模式、单会话并发及同步派发，关闭异步派发。默认会话请求超时为 300 秒。修改并发或异步设置前应验证上游行为和客户端超时。

## 客户端接入

- **Codex**：网关启动后运行 `Start-Codex-Dot.cmd`，或使用 `Start-Codex-Dot.ps1` 传入 CLI 参数。启动器使用仓库内的独立客户端配置，动态解析模型目录路径，从本机状态目录读取密钥。
- **其他 OpenAI 兼容客户端**：Base URL 设置为 `http://127.0.0.1:8789/v1`，模型为 `dot`，API Key 使用本地网关密钥。
- **Claude Code**：需要通过支持协议转换的客户端路由工具接入 Chat Completions；网关没有直接提供 Anthropic Messages 接口。

客户端应提供稳定会话标识（如 `X-Dot-Session-ID`），续聊时保留完整且一致的历史。为同一业务请求保留相同的 `Idempotency-Key`；避免自动重试和失败切换。客户端超时需覆盖网关等待时间，原生生图的等待预算为 360 秒。

## 状态与恢复

请求日志、发送回执和会话映射保存在本机 SQLite 数据库。相同幂等键和相同请求可以重放仍保留的结果；改变输入返回冲突。回复过期或结果不明时不会自动重新发送。

遇到 `unknown`、`needs_owner` 或无法重放的冲突，应先核对原 Dot 对话。不要通过删除数据库来触发重试。数据库可能包含回复及错误正文，需按本地对话数据管理。

自定义端口测试应同时指定独立的 `-StateDb` 和 `-SessionsDb`，避免与正在运行的服务共享状态。

## 项目结构

| 文件 | 职责 |
|---|---|
| `direct.py` | 登录态获取、固定上游传输、房间身份验证及命令行入口 |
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

## 测试

```powershell
py -3.11 -m unittest discover -v
```

测试使用模拟上游和回环 HTTP，覆盖协议适配、会话隔离、工具调用、图片处理、状态恢复与并发控制。通过本地测试不代表已验证真实账号或所有客户端版本。

## 已知限制

- SSE 为缓冲式输出，无法降低上游生成第一段回复前的等待时间；token usage 返回 `null`。
- JSON 格式提示不等于服务端受约束解码，不保证满足任意 JSON Schema。
- Responses 不支持 `previous_response_id`、后台响应或任意托管工具；显式原生生图仅支持已实现的路径。
- 采样、推理强度、缓存及存储等兼容参数不会直接控制 Dot 的底层行为；`store=false` 不能阻止消息进入 Dot 对话。
- 上游当前没有经过验证的原生子 agent 销毁或清空记忆接口。停止网关、关闭客户端或删除映射不等于销毁上游实例。
- 网关限定本地访问，不应通过端口转发暴露到公网。真实模式会将请求发送到账号的 Dot 对话，权限或验证失败时需由账号本人处理。
