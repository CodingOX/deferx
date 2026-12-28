# DeferX 双库交互式与高积压压测靶场（bench-lab-demo）

独立 Spring Boot 3 压测靶场工程，用于在同一套可执行 Fat JAR 上通过 Profile 切换：

- 数据库：`mysql`（MySQL 8.0，直接挂载 `docs/sql/deferx-mysql.sql`） / `postgres`（PostgreSQL 15，直接挂载 `docs/sql/deferx-postgresql.sql`）
- 唤醒模式：`db-only`（纯 DB，排除 Redis 自动装配，零探测） / `redis`（启用 Redis 6.2 低延迟唤醒与独立前缀）
- 观测栈：`observability`（Prometheus + Grafana 预置面板，抓取双副本 `app-1` 与 `app-2`）

本工程不自动创建 `deferx_task`（保持仓库权威 DDL 为唯一建表来源），仅在缺失时按方言初始化靶场专属幂等台账表 `bench_execution_ledger`。

> 仅在隔离环境使用，不要接入生产库或公开压测接口。每次并行注入请求独立创建线程池，最多 32 个线程，多个请求不共享额度。建议串行发起批次，用单次请求的 `concurrency` 调节并发；线程数或连接等待突增时先检查是否有重叠批次。

## 构建与打包

前提：本地仓库 `~/.m2` 已安装当前版本的 `deferx-spring-boot-starter`。

```bash
# 仅构建打包（跳过容器测试）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/bench-lab-demo/pom.xml clean package -DskipTests

# 含双库端到端容器测试（需本机 Docker）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn -B -f examples/bench-lab-demo/pom.xml clean package -Ddeferx.repo.root="$(pwd)"
```

如需覆盖 Spring Boot 版本：追加 `-Dspring-boot.version=3.5.16`。

## 启停命令（MySQL / PostgreSQL × 纯 DB / Redis）

默认端口映射：`app-1` `8081`、`app-2` `8082`、`prometheus` `9090`、`grafana` `3000`。

```bash
# 1) MySQL 8.0 + 纯 DB + 观测栈
SPRING_PROFILES_ACTIVE=mysql,db-only \
  docker compose -f examples/bench-lab-demo/docker-compose.yml \
  --profile mysql --profile observability up -d --build

# 2) MySQL 8.0 + Redis 6.2 + 观测栈
SPRING_PROFILES_ACTIVE=mysql,redis \
  docker compose -f examples/bench-lab-demo/docker-compose.yml \
  --profile mysql --profile redis --profile observability up -d --build

# 3) PostgreSQL 15 + 纯 DB + 观测栈
SPRING_PROFILES_ACTIVE=postgres,db-only \
  docker compose -f examples/bench-lab-demo/docker-compose.yml \
  --profile postgres --profile observability up -d --build

# 4) PostgreSQL 15 + Redis 6.2 + 观测栈
SPRING_PROFILES_ACTIVE=postgres,redis \
  docker compose -f examples/bench-lab-demo/docker-compose.yml \
  --profile postgres --profile redis --profile observability up -d --build

# 停止并清理容器（保留数据卷去掉 -v）
docker compose -f examples/bench-lab-demo/docker-compose.yml \
  --profile mysql --profile postgres --profile redis --profile observability down -v
```

常用可覆盖环境变量：`MYSQL_PASSWORD` / `POSTGRES_PASSWORD`（默认示例占位口令 `deferx_demo`）、`DEFERX_WORKER_CONCURRENCY`、`DEFERX_WORKER_SCAN_INTERVAL`（留空以保留模式感知默认值：纯 DB 1s / Redis 10s）、`DEFERX_REDIS_PREFIX`、`HIKARI_MAX_POOL_SIZE`。

## 观测入口

- 实例健康与指标：`http://localhost:8081/actuator/health`、`http://localhost:8081/actuator/prometheus`（副本 2 为 `8082`）
- Prometheus：`http://localhost:9090`
- Grafana：`http://localhost:3000`（默认账号 `admin`，占位口令 `deferx_demo`，可通过 `GRAFANA_ADMIN_PASSWORD` 覆盖），预置面板 **DeferX / DeferX Bench Lab Overview**

## 5 类压测场景 `curl` 示例

### 场景 1：集中同秒到期高积压争抢（双副本抢单）

```bash
curl -sS -X POST http://localhost:8081/api/bench/inject \
  -H 'Content-Type: application/json' \
  -d '{"batchId":"burst-1","count":2000,"keyed":false,"delayMs":3000,"spreadMs":0,"concurrency":16}' | jq
```

### 场景 2：均匀打散持续吞吐压测

```bash
curl -sS -X POST http://localhost:8081/api/bench/inject \
  -H 'Content-Type: application/json' \
  -d '{"batchId":"steady-1","count":5000,"keyed":true,"delayMs":1000,"spreadMs":30000,"concurrency":8}' | jq
```

### 场景 3：慢监听模拟（观测续租、槽满不预领与连接池水位）

```bash
curl -sS -X POST http://localhost:8081/api/bench/control \
  -H 'Content-Type: application/json' \
  -d '{"listenerDelayMs":1500,"transientFailureRatePct":0,"nonRetryableFailureRatePct":0,"idempotentLedgerEnabled":true}' | jq

curl -sS -X POST http://localhost:8081/api/bench/inject \
  -H 'Content-Type: application/json' \
  -d '{"batchId":"slow-1","count":40,"keyed":true,"delayMs":0,"spreadMs":0,"concurrency":4}' | jq
```

### 场景 4：故障注入与不可重试最终失败 + 异步通知验证

```bash
# 动态注入 20% 瞬时故障与 5% 不可重试故障（也可在 inject 中传 forceNonRetryableCount 精准触发）
curl -sS -X POST http://localhost:8081/api/bench/control \
  -H 'Content-Type: application/json' \
  -d '{"listenerDelayMs":0,"transientFailureRatePct":20,"nonRetryableFailureRatePct":5,"idempotentLedgerEnabled":true}' | jq

curl -sS -X POST http://localhost:8081/api/bench/inject \
  -H 'Content-Type: application/json' \
  -d '{"batchId":"fail-1","count":50,"keyed":true,"delayMs":0,"forceNonRetryableCount":5}' | jq
```

### 场景 5：查看双库积压/终态/通知统计并复位靶场

```bash
# 查看统计（任意副本均可查看 DB 共享状态；notifiedTerminalFailures 为本副本内存计数）
curl -sS http://localhost:8081/api/bench/stats | jq

# 读取当前控制参数
curl -sS http://localhost:8081/api/bench/control | jq

# 清空 deferx_task 与 bench_execution_ledger（需在启动靶场时显式设置 BENCH_ALLOW_RESET=true，默认返回 403）
curl -sS -X DELETE 'http://localhost:8081/api/bench/reset?resetCounters=true' | jq
```

## 安全与脱敏说明

- `docker-compose.yml` 所有宿主机端口默认仅绑定 `127.0.0.1`（可通过 `BENCH_BIND_HOST` 覆盖），独立 Fat JAR 默认 `server.address=127.0.0.1`，禁止直接暴露至不可信网络。
- `DELETE /api/bench/reset` 默认关闭（`bench.allow-reset=false`），仅在独立本地压测库按需通过 `BENCH_ALLOW_RESET=true` 开启，切勿连接共享业务库。
- `docker-compose.yml` 仅使用本地示例占位口令 `deferx_demo`，生产或共享环境务必通过环境变量覆盖。
- `BenchTerminalFailureNotifier` 仅记录脱敏后的 `DeferXTerminalFailureEvent`（不含业务载荷、业务键或 `claimToken`），并通过有界异步队列避免阻塞 Worker 收尾线程。
