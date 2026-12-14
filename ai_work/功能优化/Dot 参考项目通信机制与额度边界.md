# Dot 参考项目通信机制与额度边界

**结论**　保留当前 Dot 房间通道。只借鉴参考项目的本地协议转换、工具管理、诊断和测试方法。用户明确要求避免因参考项目额外消耗 Codex 额度，因此搁置[上次对比](./Dot%20网关对比与优化建议.md)中接入其云端线程后端的建议。

## 额度能确认到哪里

[参考项目 README](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/README.md#L3-L7) 明确说明请求使用 Codex 额度。其[账户用量读取逻辑](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L437-L443)只能查询账户限额，无法逐笔证明某个操作的扣费。关闭预热、只用一个线程或改成非流式均无法保证零额外用量。

当前项目用 [app-server 取得授权](../../direct.py#L120)，经[核验房间](../../direct.py#L349)后[发送并轮询消息](../../direct.py#L514-L595)。仅凭授权工具名称、URL 或模型名称，不能判断这条现有路径的服务端额度归属。本次未读取账号、额度或真实线程，也未改变现有服务。

**可验收的工程边界**　不接入参考项目后端，不增加模型请求、不做双发对比、不增加云端预热或子代理。对同一组已支持的请求，比较改动前后的模拟发送次数及内容。消息次数、输入长度和账户扣费分别记录，不能相互换算。

## 源码核对

| 能力 | 参考项目如何实现 | 本项目可以借鉴什么 |
| --- | --- | --- |
| 实时正文 | [线程执行器](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L1954-L2002) 先订阅，再提交用户消息。[翻译层](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/translator.mjs#L3294-L3318) 收到文字增量才输出 SSE。 | 当前上游只交付完整回复。可展示本地排队、已投递、等待、校验等状态。调整 SSE 分片无法提前拿到正文。 |
| 工具回传 | [挂起工具调用](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L872-L932)，按调用 ID [回到同一轮次](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L1776-L1813)。 | 借鉴工具名、命名空间、调用 ID 的映射和检查。保留本地工具权限及参数校验。底层原生回传需要相应的上游支持。 |
| 模型与多代理 | [模型和档位](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L1954-L1979)进入请求参数。[协作模块](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/delegation.mjs#L80-L108)仍使用指令请求主线程创建多个子代理，再观察活动事件。 | 区分请求值和已确认值。创建一个 aeon_child 线程与确认多个工作代理实际启动是两件事。保留当前模型确认，不新增代理或推理档位承诺。 |
| 续接 | [配置指纹](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/translator.mjs#L913-L929)考虑工具、模型、指令和历史。[响应链](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L740-L763)存放在内存中。 | 在现有 SQLite 会话范围内核验指纹。若支持 previous_response_id，先限定当前会话最后一次成功响应。引用失效或上下文不符时明确报错，避免自动发起新轮次。 |

## 离线实验

使用 Node 24.13.0，参考版本 [8149fb3](https://github.com/DaBinBinah/chatgpt-dot-bridge/tree/8149fb389a7374b57bfa354ba3688c53a0b3b94b)。读取的源码文件与 Git blob 哈希一致。限制文件访问，阻断网络与监听，传入虚拟凭据和内存模拟传输。筛选了 [13 项参考测试](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/test/codex-aeon.test.mjs)，覆盖协议解析、SSE、动态工具、会话隔离与模型参数，全部通过。下面 7 组为额外实验，统计的是模拟调用。

| 情况 | 观察结果 | 对网关的启示 |
| --- | --- | --- |
| 普通文本，开启默认预热池 | 预热 2 次，提交 1 次 | 包含一次备用线程预热。不能据此判断预热是否扣费。 |
| 同一输入，关闭预热池 | 预热 1 次，提交 1 次 | 关闭备用预热仍走云端线程。 |
| 两轮正常续接 | 恢复 1 次，合计提交 2 次 | 同一线程可承载后续输入。 |
| 首轮后清空内存映射，再用响应 ID 续接 | 创建新线程并把增量作为新输入，返回成功 | 引用失效时可能丢失前文。 |
| 第二轮提交时模拟回执丢失 | 两轮合计提交 3 次，使用 3 个不同的消息 ID | 存在重复投递风险。未证明实际重复执行或扣费。 |
| 第一次订阅未收到任何内容便结束 | 订阅 2 次，提交 1 次 | 单独重试读取值得保留。 |
| 只收到一段正文就正常结束流，缺少完成事件 | 下游仍收到 response.completed | 输出有内容不能代替结束回执。 |

关键实现见[备用预热条件](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L1100-L1130)、[流提前结束处理](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L1753-L1773)和[提交失败后的处理](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/aeon-client.mjs#L2055-L2064)。

## 建议先落地的本地优化

1. **跳过工具补查中的重复序列化。** [build_prompt](../../tool_bridge.py#L207-L269) 在 loaded_tools 已确定时，仍构造完整工具列表和两版压缩列表，这三次结果都不会被直接返回。将这三次尝试限定在首次装载，补查直接构造所选定义和目录。保留强制工具、全部名称、参数约束及长度检查。

   用仓库[433 个模拟工具](../../test_tool_bridge.py#L21)补查最后一个工具，内存试验前后各测 11 次，构建中位数从 **40.04 ms 降至 0.50 ms**。首次、空选择、单选和双选四组输出在统一随机 bridge_id 后逐字一致。仅测本地构建，不代表模型延迟或额度下降。

2. **兼容 additional_tools。** [参考解析器](https://github.com/DaBinBinah/chatgpt-dot-bridge/blob/8149fb389a7374b57bfa354ba3688c53a0b3b94b/lib/translator.mjs#L1305-L1310)合并顶层工具和输入项里的工具。本地同一个虚拟函数放在顶层 tools 可通过，放进 input 中的 additional_tools 被[当前适配器](../../responses_adapter.py#L79-L121)拒绝。先归一化，再复用现有校验。相同声明去重，同名冲突在发送前拒绝，不自动查询任何云端工具。

3. **在本地统计每个请求的实际投递次数。** [工具补查和修复循环](../../gateway.py#L459-L502)可能在一次 HTTP 请求中多次调用后端。区分业务发送、工具补查、协议修复、只读轮询和缓存重放。按实际发送点计数，无需调用额度接口。保留 [原回执恢复](../../direct.py#L514-L562)，不新增自动重发。

本次仅新增研究记录，实验未合入业务代码或正式测试集。
