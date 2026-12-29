# Ragent 本地环境体检与安装清单（ENV_CHECK_REPORT）

> 检查时间：2026-12-11  
> 检查模式：严格只读（未修改任何源码/配置、未安装软件、未触碰本机已有 Docker 容器与数据卷）  
> 检查路径：`D:\shixi` 与 `D:\shixi\ragent-main`

---

## 一、目录与压缩包完整性检查

### 1. `D:\shixi` 顶层内容

| 类型 | 名称 | 说明 |
| :--- | :--- | :--- |
| 目录 | `ragent-main` | 主工程目录，**无解压套娃**（根目录直接包含 `pom.xml`、`mvnw.cmd`、`README.md` 及各子模块） |
| 目录 | `ragenteval-main` | 伴随评测工程目录（已解压，包含 `agent/`、`rag/`、`README.md` 等） |
| 压缩包 | `ragenteval-main.zip` | 大小约 `2.42 MB`（`2,422,686` 字节），对应 `ragenteval-main`，已解压完成，无其他未解压的 `.zip/.rar/.7z` 包 |

### 2. `D:\shixi\ragent-main` 顶层结构与 Maven 子模块

根目录包含 **7 个 Maven 子模块**（声明于根 `pom.xml`）及配套工程目录：

- **Maven 子模块**：`framework`、`infra-ai`、`system`、`rag`、`agent`、`bootstrap`、`mcp-server`
- **前端工程目录**：`frontend`（含 `package.json` 与 `package-lock.json`）
- **脚本与资源目录**：`resources`（含 PostgreSQL 建表/初始化 SQL、Docker Compose 模板）、`scripts`、`docs`、`assets`
- **自带构建包装器**：根目录自带 `mvnw` / `mvnw.cmd` 及 `.mvn/wrapper/maven-wrapper.properties`（指向 Apache Maven `3.9.11`）

---

## 二、项目真实依赖要求（来自源码配置）

| 类别 | 真实配置项 | 源码依据 |
| :--- | :--- | :--- |
| **JDK** | Java **17**（`<java.version>17</java.version>`，编译器 `<release>17</release>`） | `pom.xml` |
| **Spring Boot** | **4.1.0** | `pom.xml` |
| **AgentScope** | **2.0.2**（`agentscope-core` + `agentscope-extensions-model-openai`） | `pom.xml` |
| **MCP SDK** | **0.17.0**（与 AgentScope 对齐） | `pom.xml` |
| **ORM / 认证 / 缓存** | MyBatis-Plus `3.5.17`、Sa-Token `1.45.0`、Redisson `4.6.1` | `pom.xml` |
| **消息队列 / 向量库 SDK** | RocketMQ Starter `2.3.6`、Milvus SDK `2.6.6`（默认使用 pgvector，未启用 Milvus） | `pom.xml`、`application.yaml` |
| **前端工程** | React `18.3.1` + Vite `5.4.3` + TypeScript `5.5.4`，使用 `package-lock.json`（npm） | `frontend/package.json` |

### 中间件依赖矩阵（来自 `bootstrap/src/main/resources/application.yaml` 与 `mcp-server/src/main/resources/application.yml`）

| 中间件 | 必需程度 | 默认地址与端口 | 默认凭据 / 库名 | 备注 |
| :--- | :--- | :--- | :--- | :--- |
| **PostgreSQL + pgvector** | **必需** | `127.0.0.1:5432` | 库 `ragent`，`postgres / postgres` | `rag.vector.type: pg`，向量与业务表共用 PostgreSQL，需启用 `CREATE EXTENSION vector` |
| **Redis** | **必需** | `127.0.0.1:6379` | 密码 `123456` | Sa-Token 登录态、Redisson 会话锁（`AgentRunGate`）、记忆锁（`AgentMemoryLock`）、提示词缓存 |
| **RocketMQ** | **默认开启（异步入库/清理/反馈）** | `127.0.0.1:9876`（NameServer） | 组 `ragent-producer_pg` | 含 3 个 `@RocketMQMessageListener` 消费者（文档分块、知识库清理、反馈），本地 `resources/docker/rocketmq-stack-5.2.0.compose.yaml` 提供编排 |
| **S3 兼容对象存储（RustFS / MinIO）** | **上传文档必需** | `http://localhost:9000` | `rustfsadmin / rustfsadmin` | `rag.storage.type: s3`，桶 `ragent-sources` / `ragent-assets`（也可切换为阿里云 `oss`） |
| **MCP Server（本仓库模块）** | **可选（体验工具调用必需）** | `127.0.0.1:9099` | 库 `ragent_bit`（`127.0.0.1:5432`，`postgres / postgres`） | 独立 Spring Boot 进程 `McpServerApplication`，`agent.mcp.servers[0].url` 指向 `http://localhost:9099` |
| **Milvus** | 可选（默认关闭） | `http://localhost:19530` | — | 仅当 `rag.vector.type=milvus` 时使用 |
| **Elasticsearch** | 可选（默认关闭） | `http://127.0.0.1:9200` | — | 默认 `rag.keyword.type: none` |
| **LightRAG / Neo4j** | 可选（默认关闭） | `http://127.0.0.1:9621` | — | 默认 `rag.graph.type: none` |
| **Langfuse** | 可选（默认关闭） | `http://localhost:3000` | — | 默认 `agent.trace.enabled: false` |
| **主后端 / 前端端口** | 应用自身 | 后端 `9090`（前缀 `/api/ragent`），前端 `5173` | — | `frontend/vite.config.ts` 将 `/api` 代理至 `http://localhost:9090` |

### SQL 初始化脚本位置

- **主库 `ragent` 建表（已包含 pgvector 扩展及截至 v2.0.0 的全部最新表结构）**：`resources/database/schema_pg.sql`
- **主库 `ragent` 初始数据（含默认管理员 `admin / admin`、内置助手人设与新版知识库工具提示词）**：`resources/database/init_data_pg.sql`
- **历史升级脚本目录**：`resources/database/upgrades/`（仅用于老版本数据库增量升级；**全新建库直接执行上面两份全量脚本即可，不要重复执行 `upgrades/`**）
- **MCP 示例商城库 `ragent_bit` 建表与数据**：`mcp-server/src/main/resources/db/bit-schema.sql`

---

## 三、本机环境体检结果

### 1. 【已就绪】本机已安装且可直接使用的软件

| 软件 | 本机实测版本 / 路径 | 结论 |
| :--- | :--- | :--- |
| **JDK & `JAVA_HOME`** | OpenJDK `21.0.13.1`（Temurin-21.0.13.1+2-LTS）<br>`JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot` | **可用**：`pom.xml` 配置了 `<release>17</release>`，JDK 21 可直接向下兼容编译与运行 Java 17 字节码（详见下方注意事项） |
| **Node.js** | `v26.13.1` | **已就绪**，满足 Vite 5 / React 18 前端运行需求 |
| **npm** | `11.20.0` | **已就绪**，`frontend` 使用 `package-lock.json`，可直接用 `npm install` / `npm run dev` |
| **Maven Wrapper** | 项目自带 `mvnw.cmd`（Maven `3.9.11`） | **已就绪**，无需必须安装全局 Maven |
| **Docker CLI** | Docker version `29.10.1`, build `c48360f` | CLI 已安装（但引擎当前未启动，见下一节） |

---

### 2. 【需调整配置 / 避让端口】已安装但需处理状态或冲突

#### ① Docker Desktop 引擎当前未启动（需先手动启动并核对 `rag-center` 容器）
- **现象**：执行 `docker ps -a` 报错 `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine`，本机当前监听端口扫描中 `5432 / 6379 / 8080 / 9090` 均无监听进程。
- **操作**：手动启动 **Docker Desktop**，待右下角鲸鱼图标就绪后，在 PowerShell 执行以下**只读命令**确认已有 `rag-center` / `pgvector` 容器的端口与名称：
  ```powershell
  docker ps -a --format "table {{.ID}}\t{{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"
  ```

#### ② PostgreSQL `5432` 端口与 `rag-center` 数据卷保护（核心避让项）
> **严禁删除或重建你原有的 `rag-center` 容器和数据卷！** 启动 Docker Desktop 后若发现 `5432` 已被 `rag-center` 的 pgvector 容器占用，请二选一：
- **方案 A（推荐，最省内存，零冲突）**：直接复用你现有的 pgvector 容器，**仅在里面新建两个独立数据库 `ragent` 和 `ragent_bit`**（不碰原有库）：
  ```powershell
  # 将 <你的pg容器名> 和 <你的pg超级用户名> 替换为 docker ps 查到的真实值
  docker exec -it <你的pg容器名> psql -U <你的pg超级用户名> -c "CREATE DATABASE ragent;"
  docker exec -it <你的pg容器名> psql -U <你的pg超级用户名> -c "CREATE DATABASE ragent_bit;"
  ```
  如果原有容器的密码不是 `postgres`，启动后端时通过环境变量或 VM 参数覆盖 `SPRING_DATASOURCE_USERNAME` / `SPRING_DATASOURCE_PASSWORD` 即可，**无需改动源码里的 `application.yaml`**。
- **方案 B（完全物理隔离）**：单独起一个新容器，宿主机端口映射到 **`15432`**，使用独立卷 `ragent_pg_data`（具体命令见下一节），启动后端时通过启动参数指定：
  ```powershell
  --spring.datasource.url=jdbc:postgresql://127.0.0.1:15432/ragent?client_encoding=UTF8
  ```

#### ③ Redis `6379` 端口与密码 `123456` 避让
- Ragent 默认连 `127.0.0.1:6379`，密码 `123456`。
- 若你现有 `rag-center` 已占用 `6379`：
  - 若可直接复用且密码不同：启动时覆盖 `--spring.data.redis.password=<现有密码>`（并可加 `--spring.data.redis.database=2` 做 DB 隔离）；
  - 若想完全隔离：用 Docker 新起容器映射到 **`16379:6379`**，启动时加 `--spring.data.redis.port=16379`。

#### ④ Maven 镜像源 `settings.xml` 缺失
- **现象**：`C:\Users\DOU\.m2\settings.xml` 不存在。首次运行 `.\mvnw.cmd` 从 Maven 中央仓库拉取 Spring Boot 4.1.0 + AgentScope 2.0.2 + Milvus/Tika 等依赖会较慢。
- **建议**：在 `C:\Users\DOU\.m2\settings.xml` 中配置阿里云 Maven 公共代理镜像（`https://maven.aliyun.com/repository/public`）。

#### ⑤ JDK 21 与项目目标 Java 17 说明
- 本机只有 JDK 21，通常情况下 `maven-compiler-plugin` 的 `<release>17</release>` 可以正常编译。
- 若后续在 IDEA 或某些插件（如 Lombok / Spotless / Mockito agent）中遇到 JDK 21 兼容告警，可额外安装 **Eclipse Temurin JDK 17** 并在 IDEA 中为该项目单独指定 Project SDK 为 17（无需卸载 JDK 21）。

---

### 3. 【缺失待安装】本机未安装的软件与中间件清单

按建议顺序逐项安装或用 Docker 启动：

#### 第 1 步：安装 Git（本机 PATH 未检测到 `git`）
- **最简安装（Windows PowerShell）**：
  ```powershell
  winget install --id Git.Git -e --source winget
  ```
- **验证命令**（重开 PowerShell 终端后执行）：
  ```powershell
  git --version
  ```

#### 第 2 步：（可选）全局 Maven / pnpm
- **Maven**：项目根目录已有 `mvnw.cmd`，**可不装全局 Maven**；如需安装：
  ```powershell
  winget install --id Apache.Maven -e --source winget
  # 验证
  mvn -v
  ```
- **pnpm**：`frontend` 使用的是 `package-lock.json`，**直接用已就绪的 `npm` 即可**；如习惯使用 `pnpm`：
  ```powershell
  npm install -g pnpm
  # 验证
  pnpm -v
  ```

#### 第 3 步：启动必需中间件（Docker 独立容器版，端口避让，不碰 `rag-center`）

> 如已选择「复用现有 pgvector / Redis 容器」，可跳过对应的 PostgreSQL / Redis 启动命令。

1. **PostgreSQL + pgvector（独立端口 `15432`，独立卷 `ragent_pg_data`）**：
   ```powershell
   docker run -d --name ragent-pgvector `
     -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=ragent `
     -p 15432:5432 -v ragent_pg_data:/var/lib/postgresql/data `
     pgvector/pgvector:pg16
   # 验证
   docker exec -it ragent-pgvector psql -U postgres -d ragent -c "SELECT version();"
   ```
2. **Redis（若 6379 空闲用 `6379:6379`，若已被占用改为 `16379:6379`）**：
   ```powershell
   docker run -d --name ragent-redis `
     -p 6379:6379 -v ragent_redis_data:/data `
     redis:7.2-alpine redis-server --requirepass 123456 --appendonly yes
   # 验证
   docker exec -it ragent-redis redis-cli -a 123456 ping
   ```
3. **S3 兼容对象存储（RustFS / MinIO，用于知识库文档上传，端口 `9000`）**：
   ```powershell
   docker run -d --name ragent-minio `
     -p 9000:9000 -p 9001:9001 `
     -e MINIO_ROOT_USER=rustfsadmin -e MINIO_ROOT_PASSWORD=rustfsadmin `
     -v ragent_minio_data:/data `
     minio/minio:latest server /data --console-address ":9001"
   # 验证（浏览器访问 http://localhost:9001 或 PowerShell 探测 9000）
   Test-NetConnection -ComputerName 127.0.0.1 -Port 9000
   ```
4. **RocketMQ 5.2.0（文档异步分块/清理消费，端口 `9876` / `10911`）**：
   项目已内置 Compose 文件，直接启动即可（使用独立项目名 `-p ragent-mq` 隔离）：
   ```powershell
   docker compose -p ragent-mq -f D:\shixi\ragent-main\resources\docker\rocketmq-stack-5.2.0.compose.yaml up -d
   # 验证
   Test-NetConnection -ComputerName 127.0.0.1 -Port 9876
   ```

---

### 4. 【API Key 待填项】跑通最小对话与 RAG 所需配置

所有模型与外部服务密钥均集中在：`bootstrap/src/main/resources/application.yaml`（推荐通过**系统环境变量**或 **IDEA Run Configuration 的 Environment Variables** 注入，避免把真实密钥写进源码文件）。

#### 跑通最小 Agent 对话 + RAG 知识库检索（必填 2 个）

| 环境变量名 | 对应 `application.yaml` 路径 | 承担角色（默认配置） |
| :--- | :--- | :--- |
| **`DEEPSEEK_API_KEY`** | `ai.providers.deepseek.api-key` | 默认 Agent 主推理模型（`agent.chat.provider: deepseek`，`model: deepseek-flash`）与深度思考档 `deep` |
| **`BAILIAN_API_KEY`** | `ai.providers.bailian.api-key` | 阿里云百炼（DashScope）：同时承担 **Embedding**（`text-embedding-v4`）、**Rerank**（`qwen3.7-text-rerank`）、**输入审核 / 问题重写 / 意图识别 / Standard 档模型**（`qwen4-35b-a3b`、`qwen3.8-flash`）以及 **图片解析 VLM**（`qwen-vl-max`） |

> 提示：如果你只有百炼 `BAILIAN_API_KEY` 而暂时没有 DeepSeek Key，可在启动参数中临时覆盖 `--agent.chat.provider=bailian --agent.chat.model=qwen4-35b-a3b` 仅凭一个 Key 跑通全链路。

#### 按需选填项（默认关闭或仅特定功能用到）

| 环境变量名 | 对应 `application.yaml` 路径 | 触发场景 |
| :--- | :--- | :--- |
| `MINERU_API_KEY` | `mineru.api-key` | 使用 MinerU 解析复杂 PDF 表格/公式 |
| `ALIBABA_CLOUD_ACCESS_KEY_ID` / `ALIBABA_CLOUD_ACCESS_KEY_SECRET` | `ragent.input-guard.aliyun.*` | 仅当 `ragent.input-guard.type=aliyun` 时需要（默认是 `llm`，走百炼） |
| `OSS_ACCESS_KEY` / `OSS_SECRET_KEY` | `rag.storage.oss.*` | 仅当 `rag.storage.type=oss` 时需要（默认是本地 `s3`） |
| `YDC_API_KEY` | `rag.search.channels.web-search.api-key` | 仅当开启联网搜索通道 `web-search.enabled=true` 时需要 |
| `ZENMUX_API_KEY` / `AIHUBMIX_API_KEY` / `HUNYUAN_API_KEY` / `MOONSHOT_API_KEY` | `ai.providers.*.api-key` | 切换至对应第三方模型供应商时需要 |
