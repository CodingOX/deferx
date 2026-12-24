# DeferX V1：Redis 最低版本与依赖引入

2026-12-23 · 版本、可选依赖、连接工厂及故障处理已确认，见 [ADR-0009](../adr/0009-optional-redis-and-failure-policy.md)。基于 [ADR-0003](../adr/0003-worker-scheduling-and-lease.md) 核对命令与自动配置，未运行 Redis 或 Starter。

## 版本与命令边界

以 **Redis 6.2.x 为正式验收下限**，同时保留 Redis 5.0 的命令写法。若有实际 5.0 存量接入方，再独立验收 5.0.14；不承诺所有更早版本可用。6.2 是验收边界，不是 Lua 的技术门槛，也不是新部署的版本推荐。

| 操作 | Redis 路径 |
| --- | --- |
| 查队头、提交后写入 | 短 Lua 用 `ZRANGE key 0 0 WITHSCORES` 读取旧队头，再 `ZADD`；仅队头提前或从空变非空时 `PUBLISH` |
| 唤醒 | 常规 `SUBSCRIBE`；通知不可靠，保留有限重查和 DB 兜底 |
| 领取候选 | 短 Lua 用 `ZRANGEBYSCORE key -inf cutoff LIMIT 0 batch` 查到期成员，非空才 `ZREM`；按空闲容量限制批量 |
| 取消与改期 | DB 提交后按任务 ID 执行 `ZREM` 或更新分值；DB 条件领取才授予执行权 |

[Redis 5.0.14 命令表](https://github.com/redis/redis/blob/5.0.14/src/server.c)和 [6.2 命令表](https://github.com/redis/redis/blob/6.2/src/server.c)均包含这些命令及 EVAL/EVALSHA。[ZRANGE BYSCORE](https://github.com/redis/redis/blob/7.2/src/commands/zrange.json) 从 6.2 才提供；[ZRANGEBYSCORE](https://github.com/redis/redis/blob/7.2/src/commands/zrangebyscore.json) 自 6.2 起已标为弃用，保留旧写法是为了兼容 5.0，后续大版本需复核。若不需要 5.0 兼容，可只用新写法，不必维护两套脚本。

[Spring Data Redis 3.0](https://github.com/spring-projects/spring-data-redis/blob/3.0.0/src/main/asciidoc/reference/redis.adoc) 与 [3.5](https://github.com/spring-projects/spring-data-redis/blob/3.5.13/src/main/antora/modules/ROOT/pages/preface.adoc) 的文档下限为 Redis 2.6；这不能证明具体客户端、代理、集群或命令权限可用。默认[脚本执行器](https://github.com/spring-projects/spring-data-redis/blob/3.5.13/src/main/antora/modules/ROOT/pages/redis/scripting.adoc)会尝试 EVALSHA，脚本未缓存时回退 EVAL。验收需覆盖缓存未命中、脚本内命令和发布订阅，不只测 PING。

## 接入规则

- 保留三个 Maven 模块。自动配置模块对 `spring-data-redis` 声明 Maven optional；聚合 Starter 不传递引入 Redis 客户端。纯 DB 模式为默认值，业务项目即使已使用 Redis，也不自动启用延迟任务加速。
- 启用时由接入方复用现有 Spring Data Redis 依赖和连接工厂；没有时可引入 [spring-boot-starter-data-redis](https://github.com/spring-projects/spring-boot/blob/v3.0.0/spring-boot-project/spring-boot-starters/spring-boot-starter-data-redis/build.gradle)，版本交给应用的 Boot BOM。显式开关 `deferx.redis.enabled=true`，不新增连接参数。
- 将引用 Redis 类型的配置单独隔离，先检查类路径，再按 [Boot 自动配置](https://github.com/spring-projects/spring-boot/blob/v3.0.0/spring-boot-project/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/data/redis/RedisAutoConfiguration.java) 顺序解析唯一可选用的 RedisConnectionFactory。显式启用却缺依赖、没有可用工厂或多工厂无首选时启动报错，不能仅因条件不匹配就静默跳过。
- 工厂已配置但服务暂不可达，与缺少依赖不同：启动或运行中断连均不阻断 DB 调度。订阅建立、重连与失败处理不得阻塞 DB Worker；恢复订阅后主动重查队头。

## 实库验收清单

覆盖无 Redis 类路径、已有 Redis 但未开启、显式启用却缺配置、启动时离线、运行中断连重连、队头提前与漏收通知、两个 Worker 并发弹出及 DB 兜底。分别记录 Boot、驱动、服务版本和拓扑；单机结果不外推到 Cluster 或托管代理。

后续实库结果见 [#10 Redis 故障核验](./2026-12-24-redis-failure-verification.md) 和 [W-01 核验](./2026-12-23-w01-verification.md)。
