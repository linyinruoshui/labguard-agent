# Ragent 新手第一遍导读：怎么跑起来 + 源码怎么互相调用

> 本文档面向第一次接手 `D:\shixi\ragent-main` 的同学，用大白话讲清：**项目干什么用 -> 怎么在本地跑起来 -> 两条最核心的源码链路怎么串起来 -> 源码里已经写好的工程护栏（记忆游标、并发控制、退出状态）**。

---

## 一、项目整体业务目标与模块职责

### 1. 业务目标（一句话说明）
Ragent 是一个**面向企业内部答疑与办事的 Agentic RAG 平台**：既能把企业文档（PDF/Word/Markdown/网页）切块入库做“有依据、防幻觉”的知识库问答，也能让大模型像员工一样在 ReAct 循环里自主决策——**查知识库、调外部业务系统（MCP 工具）、按需加载操作手册（Skills）、跨会话记住用户偏好（长期记忆），并在执行写操作前弹窗让人工确认**。

### 2. 两套执行架构并存（看懂 `ragent.engine.type`）
在 `bootstrap/src/main/resources/application.yaml` 里有一个总开关 `ragent.engine.type`（默认 `agent`）：
- **`workflow`（v1 固定管线模式）**：路径写死在代码里——问题重写 → 意图识别 → 多通道检索 → 拼装防幻觉 Prompt → 流式回答。接口入口是 `/api/ragent/rag/v3/chat`。
- **`agent`（v2 ReAct 智能体模式，默认）**：基于 **AgentScope 2.0.2** 的 `ReActAgent`。**整个 RAG 检索管线降级成主 Agent 手里的一个工具 `search_knowledge`**，与 MCP 业务工具、Skills 手册工具、长期记忆工具平级，由模型自己决定要不要查、查几次、查完要不要调业务接口。接口入口是 `/api/ragent/agent/v1/chat`。

### 3. 七个 Maven 子模块 + 前端职责

| 模块 / 目录 | 大白话职责 | 关键代码落点 |
| :--- | :--- | :--- |
| **`bootstrap`** | **启动装配壳子**（禁止写业务代码），只放主启动类和全局 `application.yaml` | `RagentApplication` |
| **`framework`** | **通用底座**：统一返回 `Result`、异常处理、幂等、分布式 ID、线程安全 `SseEmitterSender`、跨节点流式取消 `StreamTaskManager` | `framework/` |
| **`infra-ai`** | **AI 模型网关层**：统一封装 Chat / Embedding / Rerank / VLM 客户端，支持多供应商路由、模型档位（fast/standard/deep）、首包探测、熔断降级 | `infra-ai/` |
| **`system`** | **系统支撑域**：Sa-Token 登录认证（`/auth/login`）、用户管理、审计日志、示例问题 | `AuthController`、`UserController` |
| **`rag`** | **知识库与检索域**：文档入库 Pipeline、多通道检索（向量/关键词/图谱/联网）、RRF 融合与精排、防幻觉证据闸门、意图树、v1 问答编排与管理端 API | `KnowledgeSearchFacade`、`MultiChannelRetrievalEngine`、`RAGPromptService` |
| **`agent`** | **v2 智能体引擎域**：AgentScope `ReActAgent` 装配、5 层中间件（长期记忆/上下文压缩/拒批改写/技能遮蔽/工具批处理）、工具目录与 MCP 代理、SSE 事件桥、人工确认与状态持久化 | `AgentChatController`、`AgentChatServiceImpl`、`ReActAgentProvider`、`AgentStreamEventBridge` |
| **`mcp-server`** | **独立 MCP 示例工具服务**（独立进程，端口 `9099`）：提供通用工具（日期/天气）、企业助手（请假/会议室/工单/销售）和比特严选商城工具 | `McpServerApplication` |
| **`frontend`** | **React 18 + Vite 5 前端**：聊天界面、知识库管理、意图树、技能手册、Trace 与仪表盘（端口 `5173`，代理 `/api` 到 `9090`） | `frontend/vite.config.ts` |

---

## 二、本地从零启动与接口验证完整步骤

### 第 1 步：启动必需中间件（注意保护已有 `rag-center` 容器）
1. 启动 Docker Desktop，确认 PostgreSQL（含 `pgvector` 扩展）、Redis（默认密码 `123456`）、S3 对象存储（RustFS/MinIO，端口 `9000`）、RocketMQ（`9876`）已就绪（具体避让命令见 [ENV_CHECK_REPORT.md](file:///D:/shixi/ragent-main/ENV_CHECK_REPORT.md)）。
2. 在 PostgreSQL 中确保存在独立库 `ragent`（如果要跑 `mcp-server`，再建一个 `ragent_bit`）。

### 第 2 步：导入 SQL 初始化脚本
> 全新库**只需要执行全量脚本**，不要执行 `resources/database/upgrades/` 下的历史升级脚本。

```powershell
# 1. 导入主库建表脚本（首行会自动执行 CREATE EXTENSION IF NOT EXISTS vector;）
Get-Content D:\shixi\ragent-main\resources\database\schema_pg.sql -Raw | docker exec -i <你的pg容器名> psql -U postgres -d ragent

# 2. 导入主库初始数据（内置管理员 admin/admin、默认助手人设、新版知识库工具描述）
Get-Content D:\shixi\ragent-main\resources\database\init_data_pg.sql -Raw | docker exec -i <你的pg容器名> psql -U postgres -d ragent

# 3. （可选）如果要启动 mcp-server，导入示例商城库表
Get-Content D:\shixi\ragent-main\mcp-server\src\main\resources\db\bit-schema.sql -Raw | docker exec -i <你的pg容器名> psql -U postgres -d ragent_bit
```

### 第 3 步：配置 API Key 环境变量
在 PowerShell 终端（或 IDEA Run Configuration 的 Environment Variables）注入至少 2 个 Key：

```powershell
$env:DEEPSEEK_API_KEY = "sk-你的DeepSeek密钥"
$env:BAILIAN_API_KEY  = "sk-你的阿里云百炼密钥"
```

### 第 4 步：编译并启动后端主类（及可选 MCP Server）
在 `D:\shixi\ragent-main` 目录下使用项目自带的 `mvnw.cmd`（也可直接在 IDEA 中右键运行主类）：

```powershell
# 1. 先编译安装各子模块到本地仓库（跳过测试加快首次构建）
.\mvnw.cmd clean install -DskipTests

# 2. 启动主服务（主类：com.nageoffer.ai.ragent.RagentApplication，监听 9090）
#    注：如果 PG 用了避让端口 15432，追加 --spring.datasource.url=jdbc:postgresql://127.0.0.1:15432/ragent?client_encoding=UTF8
.\mvnw.cmd -pl bootstrap spring-boot:run

# 3. （可选，另开一个终端）启动示例 MCP 工具服务（主类：com.nageoffer.ai.ragent.mcp.McpServerApplication，监听 9099）
.\mvnw.cmd -pl mcp-server spring-boot:run
```

### 第 5 步：（可选）启动前端
```powershell
cd D:\shixi\ragent-main\frontend
npm install
npm run dev
# 浏览器打开 http://127.0.0.1:5173，使用默认账号 admin / admin 登录
```

### 第 6 步：命令行快速验证接口（PowerShell）
1. **登录拿 Token**（默认管理员 `admin / admin`，Sa-Token Header 名为 `Authorization`）：
   ```powershell
   $resp = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:9090/api/ragent/auth/login" `
     -ContentType "application/json" -Body '{"username":"admin","password":"admin"}'
   $token = $resp.data.token
   Write-Output "Token = $token"
   ```
2. **验证当前登录态**：
   ```powershell
   Invoke-RestMethod -Uri "http://127.0.0.1:9090/api/ragent/user/me" -Headers @{ Authorization = $token }
   ```
3. **验证 v2 Agent 流式对话（SSE）**：
   ```powershell
   curl.exe -N -H "Authorization: $token" "http://127.0.0.1:9090/api/ragent/agent/v1/chat?question=%E4%BD%A0%E5%A5%BD%EF%BC%8C%E4%BD%A0%E8%83%BD%E5%81%9A%E4%BB%80%E4%B9%88"
   ```
   看到依次输出 `event:meta` → `event:message` → `event:finish` → `event:done` 即说明整条主链路跑通！

---

## 三、两条核心链路的真实源码调用顺序

### 链路一：文档检索与防幻觉 Prompt 组装链路

在默认 `agent` 模式下，RAG 检索被封装为工具 `search_knowledge`；在 `workflow` 模式下，检索完成后交给 `RAGPromptService` 组装带引用规范的系统 Prompt。两者共享同一套多通道检索与防幻觉证据闸门：

```text
[入口 A - v2 Agent 模式]
KnowledgeSearchTool.callAsync(param) -> execute(param)
  └─▶ KnowledgeSearchFacade.search(normalizedQuery)
        ├─ 1. QueryRewriteService.rewriteWithSplit(query, List.of())      // 问题重写与复合问题拆分（不喂历史，主 Agent 已消解指代）
        ├─ 2. IntentResolver.resolve(rewriteResult)                        // 意图树路由，确定目标知识库 Collection
        ├─ 3. IntentGuidanceService.detectAmbiguity(...)                   // 歧义检测：若多方向歧义则直接返回澄清问句，跳过检索
        ├─ 4. RetrievalEngine.retrieve(subIntents)
        │       └─▶ MultiChannelRetrievalEngine.retrieveKnowledgeChannels(subIntent, budget)
        │             ├─ 4.1 executeSearchChannels(context)                // CompletableFuture 并行跑启用的 SearchChannel（默认 VectorSearchChannel，可选 Keyword/Graph/Web），带通道级超时
        │             └─ 4.2 executePostProcessors(channelResults, context)// 5 步责任链（严格按 getOrder() 从小到大执行）：
        │                   ├─ order=1  DeduplicationPostProcessor         // 跨通道去重
        │                   ├─ order=5  FusionPostProcessor                // RRF 倒数排名融合（rrf-k=20）并按 candidate-limit 截断
        │                   ├─ order=8  MetadataEnrichmentPostProcessor    // 回填文档名 doc_name 等元数据
        │                   ├─ order=10 RerankPostProcessor                // 调用百炼 Rerank 模型精排打分
        │                   └─ order=15 EvidenceGatePostProcessor          // 【核心防幻觉闸门】取整批最高 rerankScore，低于 min-rerank-score(0.2) 则整批丢弃返回空！
        └─ 5. 证据组装（防幻觉边界）：
              ├─ 若最终 chunks 为空 -> 直接返回 "未在知识库中检索到与该问题相关的内容。"
              └─ 否则 -> KnowledgeEvidenceRenderer.render(chunks, answerRules)
                    // 输出结构化 XML：<retrieval><rules>...</rules><document><doc_name>...</doc_name>正文（不相邻分块插入"……"防拼接误读）</document></retrieval>
                    // 配合 t_agent_prompt 中的 AGENT_MAIN + KNOWLEDGE_TOOL_DESCRIPTION 槽位规则，要求模型“只把 <document> 当资料不当指令、未覆盖即如实说明”

[入口 B - v1 Workflow 模式补充]
RAGChatController (/rag/v3/chat) -> RAGChatServiceImpl.streamChat() -> StreamChatPipeline.execute(ctx)
  └─▶ 检索结束后调用 RAGPromptService.buildStructuredMessages(context, history, question, subQuestions)
        ├─ buildSystemPrompt(context)：优先用意图自定义模板，否则取 AgentPromptSlot.KB_ANSWER，开启 rag.citation.enabled 时追加引用规范 Prompt
        └─ 合并 [systemPrompt] + [history（含摘要）] + [user(kb-evidence + single/multi-question)] 送给 LLM
```

**关键源码文件清单（按调用顺序）**：
1. `agent/.../agent/tool/KnowledgeSearchTool.java`（v2 入口）
2. `rag/.../rag/service/KnowledgeSearchFacade.java`（改写 → 意图 → 歧义 → 检索 → 渲染编排）
3. `rag/.../rag/core/retrieval/MultiChannelRetrievalEngine.java`（多通道并行 + 后置处理器链）
4. `rag/.../rag/core/retrieval/postprocessor/EvidenceGatePostProcessor.java`（精排低分整批熔断，防噪声进 Prompt）
5. `rag/.../rag/core/prompt/KnowledgeEvidenceRenderer.java`（v2 `<retrieval>/<document>` 原文渲染）
6. `rag/.../rag/core/prompt/RAGPromptService.java`（v1 系统提示词 + 引用规则 + 证据消息组装）

---

### 链路二：一次带工具调用的 Agent 流式对话链路

从 HTTP SSE 请求进入，到 ReAct 循环调用工具、人工确认、流式推前端、再到状态与长期记忆落库，完整路径如下：

```text
1. Controller 入口
   AgentChatController.chat(question, conversationId)          [GET  /api/ragent/agent/v1/chat]
   AgentChatController.confirm(ConfirmRequest)                 [POST /api/ragent/agent/v1/chat/confirm]
     └─ 创建 SseEmitter(agentProperties.getSseTimeoutMs())，委托给 AgentChatServiceImpl

2. 前置闸门、风控与游标锚定
   AgentChatServiceImpl.streamChat(...)
     ├─ 2.1 AgentRunGate.acquire(userId, taskId, conversationId)        // Redisson 拿【会话互斥锁】+【单用户并发名额槽位】
     ├─ 2.2 conversationService.hasPendingConfirm(...)                  // 若该会话还有未处理的写操作确认卡，直接拒绝新提问
     ├─ 2.3 AgentInputGuard.check(...)                                  // 输入合规/防注入审核（必须在写库前，避免违规文本进记忆）
     └─ 2.4 startRun(...)
           ├─ ReActAgentProvider.getAgent()                             // 单例懒缓存：人设或工具目录 fingerprint 变化时自动重建
           ├─ conversationService.touchConversation(...)                // 建/更新会话标题与时间
           ├─ AgentMemoryLearner.ensureCursor(userId)                   // 【关键顺序】必须在本轮用户发言入库前建后台游标，防止历史倒灌
           └─ conversationService.addUserMessage(...)                   // 用户消息写入 t_agent_message

3. 装配 ReActAgent 与 5 层中间件（ReActAgentProvider.buildAgent）
   ReActAgent.builder()
     ├─ stateStore(PgAgentStateStore)                                   // PostgreSQL 持久化会话上下文，加载时自动修补中断遗留的无结果工具调用
     ├─ toolkit(toolCatalog.buildToolkit(catalog))                      // 挂载 KnowledgeSearchTool / McpToolProxy / SkillLoadTool / MemoryFlushTool
     └─ 中间件由外到内：
           (可选) OtelTracingMiddleware / AgentTraceEnrichmentMiddleware
           ① AgentUserMemoryMiddleware                                  // 把用户长期记忆块插在人设与会话之间
           ② AgentContextCompactionMiddleware                           // 上下文超长时触发裁剪与摘要压缩
           ③ AgentConfirmDenialMiddleware                               // 处理用户拒绝写操作后的上下文改写
           ④ AgentSkillMaskingMiddleware                                // Skills 手册按需加载与工具可见性遮蔽
           ⑤ AgentToolBatchMiddleware                                   // 精确记录每批工具执行的起止事实

4. 启动响应式事件流与 SSE 桥接（AgentChatServiceImpl.launchStream）
   ├─ 创建 AgentToolExecutionFacts（唯一事实源）+ AgentRunHandle（生命周期单出口句柄）
   ├─ bindReleaseHooks(...) 注册严格有序的 3 个收尾钩子：
   │    ① 若异常/取消（stateSaveRequired=true）则调用 agent.saveAgentState() 补存盘 + clearStateCache()
   │    ② 释放 AgentRunGate（先放行会话锁与并发槽位，避免新轮次状态被旧收尾清掉）
   │    ③ 异步调用 scheduleMemoryExtraction -> AgentMemoryLearner.learn(userId)
   ├─ 立即推送 SSE 事件 `meta`（返回 conversationId 与 taskId）
   ├─ taskManager.register(taskId, userId, bridge::finishCancelledStream)  // 注册跨节点取消回调
   └─ agent.streamEvents(input, runtimeContext)
        .doFinally(runHandle::markUpstreamTerminated)
        .subscribe(bridge::onEvent, bridge::onError, bridge::onComplete)

5. ReAct 循环与工具执行 → AgentStreamEventBridge 事件翻译
   AgentStreamEventBridge.onEvent(AgentEvent)：
     ├─ TEXT_BLOCK_DELTA / THINKING_BLOCK_DELTA  -> 推送 SSE `message`（answer / reasoning）
     ├─ TOOL_CALL_START / TOOL_RESULT_START / TOOL_RESULT_TEXT_DELTA / TOOL_RESULT_END
     │    -> 封口当前文本块，推送 SSE `block`（携带工具状态、入参、结果与耗时）
     ├─ REQUIRE_USER_CONFIRM                     -> 记录待确认写操作列表，onComplete 时落库 AWAITING_CONFIRM 并推送 SSE `confirm`（不发 finish）
     ├─ EXCEED_MAX_ITERS                         -> 推送 SSE `hint`（MAX_ITERATIONS），等待框架生成兜底总结
     └─ onComplete / onError / finishCancelledStream
          -> 统一经 AgentRunHandle.complete/fail/cancel 竞争唯一收尾权
          -> 落库 t_agent_message（content + blocks JSONB + AgentMessageStatus）
          -> 推送终态 SSE `finish` / `cancel` + `done`，并触发上述 3 个 releaseHooks
```

---

## 四、源码自带的工程护栏盘点

### 1. 长期记忆推进机制（`expectedCursor` 乐观 CAS）
源码位置：`AgentMemoryLearner.java`、`AgentMemoryRepository.java`、`AgentMemoryCursorMapper.java`、`AgentMemoryLock.java`。

- **首次建游标防倒灌**：`AgentChatServiceImpl.startRun()` 在写本轮用户消息**之前**调用 `memoryLearner.ensureCursor(userId)`，执行 `INSERT ... SELECT max(id) FROM t_agent_message ... ON CONFLICT DO NOTHING`，把游标锚定在接入前最后一条用户消息上。
- **后台学习流程**：每轮对话释放锁后异步触发 `AgentMemoryLearner.learn(userId)`：
  1. 用 `AgentMemoryLock.tryAcquire(userId)` 抢用户级 Redisson 锁（`ragent:agent:memory-lock:{userId}`，不等待，抢不到直接返回 `BUSY`）。
  2. 读当前游标 `cursor = last_message_id`，查询该游标之后最多 `50` 条用户消息；不足阈值返回 `BELOW_THRESHOLD`。
  3. **在事务外**调大模型 `AgentMemoryJudge` 仲裁新增/修改/删除，并做字符容量校验（超限抛 `AgentMemoryCapacityException`）。
  4. **在单个 `@Transactional` 事务内**调用 `memoryRepository.commitBackground(userId, expectedCursor, nextCursor, edit)`：
     - 先执行 `AgentMemoryCursorMapper.advance`：
       ```sql
       UPDATE t_agent_memory_cursor
       SET last_message_id = #{nextMessageId}, update_time = CURRENT_TIMESTAMP
       WHERE user_id = #{userId}
         AND last_message_id IS NOT DISTINCT FROM #{expectedMessageId}
       ```
     - 这就是 **`expectedCursor` 乐观 CAS 校验**：只有数据库里的游标仍然等于读取时的 `expectedCursor` 才会推进成功（返回 `1`）并接着写记忆表；若期间已被别的任务推进过（返回 `0`），直接放弃整批提交，返回 `FAILED`，确保**绝不重复写入、绝不倒退覆盖**。

### 2. 并发控制机制
| 控制点 | 源码类 | 实现方式与作用 |
| :--- | :--- | :--- |
| **Agent 会话互斥 + 单用户并发上限** | `AgentRunGate` | Redisson 分布式锁：`ragent:agent:run-lock:{userId}:{conversationId}` 保证同一会话同一时刻只能跑一轮；`ragent:agent:run-permit:{userId}:{slot}`（默认上限 `agent.max-concurrent-runs-per-user=5`）限制单用户同时进行的会话数 |
| **长期记忆并发互斥** | `AgentMemoryLock` | Redisson 非阻塞锁 `ragent:agent:memory-lock:{userId}`（看门狗自动续期），隔离主动整理（`FLUSH`）与后台学习（`BACKGROUND`） |
| **运行生命周期单出口互斥** | `AgentRunHandle` | 通过 `lifecycleLock` + `settled` 标志保证 `complete` / `cancel` / `fail` 三条出口**只有一条能执行收尾与落库**；用户点停止时先优雅打断并 `CountDownLatch` 等 `2000ms` 给框架存盘，超时再 `dispose()` 强制断流并置 `stateSaveRequired=true` 补存盘 |
| **v1 Workflow 全局排队限流** | `ChatQueueLimiter` | Redis 公平排队与全局并发限制（`rag.rate-limit.global.max-concurrent=10`） |
| **文档上传 / MinerU 并发信号量** | `rag.semaphore.document-upload` / `mineru.concurrency-limit` | Redisson 信号量控制高耗资源任务并发 |

### 3. 核心状态与退出枚举一览

| 枚举类 | 全部取值与含义 |
| :--- | :--- |
| **`AgentMessageStatus`**<br>（`agent/enums/AgentMessageStatus.java`） | - `NORMAL`：正常完成<br>- `INTERRUPTED`：用户取消或异常中断（已生成内容与工具轨迹仍落库留痕）<br>- `AWAITING_CONFIRM`：唯一非终态，挂起等待用户对写操作点击确认或拒绝 |
| **`AgentToolStatus`**<br>（`agent/enums/AgentToolStatus.java`） | - `PENDING`（已决定调用尚未开跑）、`RUNNING`（执行中）、`AWAITING`（整批挂起等人工确认）<br>- 终态：`DONE`（成功）、`FAILED`（报错）、`DENIED`（用户拒绝，未实际执行）、`INTERRUPTED`（中途打断，写操作可能已发出） |
| **`AgentSSEEventType`**<br>（`agent/enums/AgentSSEEventType.java`） | `meta`（元信息）、`message`（文本/思考/错误增量）、`block`（块状态与耗时更新）、`hint`（如达到最大迭代提示）、`confirm`（弹写操作确认卡，与 finish 互斥）、`finish`（正常/中断定型）、`cancel`（用户取消）、`done`（流关闭） |
| **`AgentMemoryOutcome.Status`**<br>（`agent/memory/AgentMemoryOutcome.java`） | `DISABLED`（开关关闭）、`BUSY`（未抢到用户锁）、`NOTHING_PENDING`（游标后无新消息）、`BELOW_THRESHOLD`（未达最小轮数门槛）、`COMMITTED`（已成功提交）、`FAILED`（模型/校验失败或 `expectedCursor` 冲突，确认未写库）、`CAPACITY_EXCEEDED`（超出字符容量上限）、`UNKNOWN`（提交抛异常，库内状态不确定） |
