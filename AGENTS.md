# LabGuard 开发与验证约定

## 边界

- 仅在独立副本和单独的阶段分支开发。原始工程始终只读，不在其中运行构建、格式化或 Git 写操作。保留 Ragent 上游说明、Apache-2.0 许可证、署名和文件头。
- 基础包沿用 `com.nageoffer.ai.ragent`。依赖方向为 `bootstrap → agent → rag`，下游可见的共用配置放在 `rag.labguard.config`。新增 Mapper 须落在已经显式扫描的范围内，或另行精确注册。
- 单例 Agent 和工具不得保存请求状态。身份以服务端认证为准。用用户、会话、原始问题消息 ID 关联确认续跑，不能用每段变化的 `taskId` 代替。保留原有技能遮蔽、预览和权限检查。
- 只用 SDK 公开接口。不要修改或复制 SDK，不跳过审批，不自动推进下一阶段。提交采用逐项审查的清单，不纳入本机材料、`.env`、凭据、实测正文、构建产物或运行报告。检查全部拟首次发布的提交。不得强推、自动合并或直接推到默认分支。
- 独立基线将凭据改为外部输入，移除了演示登录预填。数据库初始化如需管理员种子，须由获准环境在会话中提供 `ragent.bootstrap_password`。离线测试不执行初始化脚本。SSE 超时须大于零并小于本地任务保留期。

## 配置与测试分层

Java 默认值和 `bootstrap` 配置中的 `labguard.{task-memory,wiki,fast-slow-compact,batch-barrier,evidence-verifier}.enabled` 全部为 `false`。当前仅验证绑定，打开任一项不会启用业务功能。`agent` 与 `workflow` 原条件装配应保持不变。

使用 JDK 21、Maven Wrapper 3.9.11、Java 17 字节码、Spring Boot 4.1.0 和 AgentScope 2.0.2。在独立副本根目录使用新的 PowerShell 7 进程。以下命令假设 Wrapper 和依赖已预置在本机可用的缓存，缺包须先通过获准的构建依赖源准备。禁止用真实服务补齐测试结果。

```powershell
$ErrorActionPreference = 'Stop'
Get-ChildItem Env: | Where-Object {
    $_.Name -match 'API_KEY|^OTEL_|^LANGFUSE_|^RAGENT_|^MCP_|^SPRING_|LIVE_TEST|^ALIYUN_|_ACCESS_KEY|_SECRET_KEY|_DB_PASSWORD|^(_JAVA_OPTIONS|JAVA_TOOL_OPTIONS|JDK_JAVA_OPTIONS|MAVEN_OPTS|MVNW_REPOURL|LABGUARD_PROBE_DIR)$'
} | ForEach-Object { [Environment]::SetEnvironmentVariable($_.Name, $null, 'Process') }
$evidence = New-Item -ItemType Directory -Path (Join-Path .. ("phase0-" + [guid]::NewGuid().ToString('N')))
$excludes = Join-Path $evidence.FullName 'offline-excludes.txt'
@(
    'RagentCoreApplicationTests', 'InvoiceIndexDocumentTests', 'SiliconFlowEmbeddingServiceTests',
    'SimpleIntentClassifierTests', 'MultiQuestionRewriteServiceTests', 'QueryRewriteTests',
    'ConversationMessageServiceTests', 'MilvusCollectionTests'
) | ForEach-Object { "**/$_.java" } | Set-Content -Encoding utf8 -LiteralPath $excludes
$env:MAVEN_ARGS = '--offline --batch-mode -Dspotless.apply.skip=true "-Dsurefire.excludesFile=' + $excludes + '"'
.\mvnw.cmd --version
if ($LASTEXITCODE) { throw 'Wrapper failed' }
foreach ($suite in @('probes', 'agent', 'bootstrap')) {
    $env:LABGUARD_PROBE_DIR = (New-Item -ItemType Directory -Path (Join-Path $evidence.FullName $suite)).FullName
    if ($suite -eq 'probes') {
        .\mvnw.cmd -pl bootstrap -am test '-Dtest=LabGuard*Test' '-Dsurefire.failIfNoSpecifiedTests=false'
    } else {
        .\mvnw.cmd -pl $suite -am test
    }
    $code = $LASTEXITCODE
    if ($code) { throw "$suite failed ($code)" }
}
```

- 探针层走真实 `ReActAgent.streamEvents` 和 `PermissionMode.DEFAULT`，用脚本模型、内存 Mapper、合成工具和模拟外部传输。每轮证据使用新目录。检查 Surefire 是否确实发现并运行各类探针，不能只看构建退出码。
- 回归层分别检查两条模块链，保留每轮独立的 Surefire XML。`bootstrap -am` 已含 `agent`，不要相加。以上八个外部集成类单列排除，另列条件禁用与假设中止。Live、数据库、模型、MCP 和容器验证须单独授权并隔离。

## Phase 0 探针结论

- 单工具成功结果先保存，再在 `AgentToolBodyTracer.trace` 登记执行事实前转为短引用。最外层再替换会让取消补帧泄漏原件。测试走 `PgAgentStateStore` 的真实编解码与实例重建，未验证 PostgreSQL。内容追踪可能记录模型参数，敏感参数只从可信上下文注入，关闭内容采集。确认卡也会展示模型提交的原始参数。
- 前缀仅构建模型视图，保留旧历史对象的原引用。克隆旧消息会使现有压缩逻辑跳过本轮。装饰器保留 `ToolBase` 的权限、只读属性和预览。
- 批次为 `RESTRICTED`。混批能在首次预览前识别，正常读段可重叠并按序回填。拒绝能改变结果顺序，读失败或协作中断后仍可能执行写。取消后的补缺结果不能证明外部未写入。保留 `needsConfirm = confirmConfigured || !Boolean.TRUE.equals(readOnlyHint)` 和原审批路径，批次开关保持关闭。后续并发仅限服务端显式只读组合工具内部。
