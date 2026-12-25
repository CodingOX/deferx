# DeferX V1 · #11 C1 事件兼容发布核验记录

2026-12-24 · 对应 GitHub Issue `#11`。本文只记录本机 L1 与双库容器实测，不替代规格，不宣称 V1 整体通过，**不替代独立评审**。

## 结论

C1 消费端按任务行 `business_key` 复核事件标识已落地，并在 MySQL 5.7.44 / PostgreSQL 15.20 实测：

- 解码后的键与任务行一致时进入监听并写 SUCCESS
- 不一致时不进入监听
- 同键活跃任务第二次 `schedule` 返回 `ScheduleResult.AlreadyExists`（非抛异常），`find` 按键定位到同一任务 ID
- 旧 JSON 缺新增可选字段时新类型按 `null` 还原并可消费；新 JSON 多出可选字段时旧类型忽略未知属性（`FAIL_ON_UNKNOWN_PROPERTIES=false`）并可消费

JDK 17.0.15。命令模板：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=DeferXEventCodecC1Test

JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlIssue11C1ContainerTest
```

## 切片证据

| 切片 | 行为 | RED | GREEN |
| --- | --- | --- | --- |
| 1 | 四参 `decode` 按 `business_key` 复核 | [c1-slice1-red](artifacts/2026-12-24-c1-slice1-red/) | [c1-slice1-green](artifacts/2026-12-24-c1-slice1-green/) · `DeferXEventCodecC1Test` 9/9 |
| 2 | Worker 领取后键不一致不得进监听 | [c1-slice2-red](artifacts/2026-12-24-c1-slice2-red/) | [c1-slice2-green](artifacts/2026-12-24-c1-slice2-green/) · `DeferXWorkerUnitTest` 8/8 |
| 3 | 双库匹配键 SUCCESS / 错键不进监听 | 无独立产品 RED（生产已在 1/2 落地，容器首跑即绿） | [c1-slice3-green](artifacts/2026-12-24-c1-slice3-green/) · 双库 2/2 |
| 4 | 补齐同键去重、按键定位、旧 JSON 缺可选字段 | 无独立产品 RED | [c1-slice4-green](artifacts/2026-12-24-c1-slice4-green/) · MySQL 14.276s / PostgreSQL 6.702s，双库 4/4 |

实现要点：锁定行选出 `business_key`；`DeferXEventCodec.decode(payload, eventClass, keyDescriptor, persistedBusinessKey)` 先确认 JSON 属性存在且非 null，再与任务行精确比较。事件键描述符与事件类一对一，测试不得把旧版 `KeyDescriptor` 套到新事件类型。

## AC2（发布前提，不自动探测）

规格明确：**不要求 Starter 自动发现其他副本的声明**。本轮只锁消费端复核：JSON 不变但标识对不上时不得进监听。停旧写入、排空或迁移活跃任务、退出不兼容副本，仍是接入方发布清单，Starter 不代做。

## AC3（失败策略边界）

键不一致走现有解码失败路径：不进监听。本轮容器断言行仍为 PROCESSING（`#9` C2 失败回写未合入本工作区）。C2 合入后应改为按监听退避写回 PENDING 并记录失败原因，不在本票范围改失败写回。

## 2026-12-25 `#19` 评审整改（C1-01～C1-05）

针对 `#19` 独立只读评审发现的 2 项 P1 与 3 项 P2 完成一并修复与双库重测：

- **C1-01（P1，删键拦截）**：`DeferXEventCodec.decode` 在 `keyDescriptor == null` 时新增检查：若任务行 `business_key != null`，拒绝消费并抛脱敏 `IllegalStateException`，防止删 `@DeferXKey` 版本静默消费存量有键任务。L1 与 Worker 单测先 RED 后 GREEN；双库覆盖增/删 `@DeferXKey` 反例均收敛为 `FAILED`、`attempts=1`、`last_error=DECODE:*` 且不进监听。
- **C1-02（P1，验收补齐）**：L1 补齐 `String` 缺键/`null`、装箱 `Long` 缺键与默认 `0L` POJO 缺键防回归用例；双库容器（`MySqlIssue11C1ContainerTest` / `PostgresIssue11C1ContainerTest`）统一注册 `SNAKE_CASE` Web `ObjectMapper`，扩展为 7/7：正向匹配写/读隔离、旧→新跨版本 `find`/`AlreadyExists`、新→旧跨版本 `find`/`AlreadyExists`、合法 `0`/`""` 端到端消费、错键拒收、缺键/`null`/标量类型漂移拒收、增/删 `@DeferXKey` 反例拒收。
- **C1-03（P2，报错与日志脱敏）**：`DeferXEventCodec` 异常消息不再拼入 `persistedBusinessKey` / `decoded` 原值（序列化/反序列化/编码异常仅保留异常简单类名）；`DeferXWorker` 解码失败日志仅输出 `taskId`、`eventType` 与 `DeferXLastErrorSanitizer.decodeFailure(ex)`。
- **C1-04（P2，标量类型校验与单次解析）**：反序列化前按 `DeferXKeyType` 校验 JSON 节点类型（`STRING`/`UUID` 须为文本，`INT`/`LONG` 须为整数），并改用 `mapper.treeToValue(root, eventClass)` 避免二次 JSON 解析。
- **C1-05（P2，测试健壮性与文档口径）**：双库 `armHold()` 全部包入 `try/finally` 释放，每个用例独立启停 `SpringApplication`；修正本文第 11～12 行关于 `ScheduleResult.AlreadyExists` 与未知属性忽略的表述。

证据原件：

- RED：[2026-12-25-issue19-c1-fix-red](artifacts/2026-12-25-issue19-c1-fix-red/)（`Tests run: 21, Failures: 9, Errors: 0, Skipped: 0`，exit 1）
- GREEN：[2026-12-25-issue19-c1-fix-green](artifacts/2026-12-25-issue19-c1-fix-green/)（`DeferXEventCodecC1Test` 20/20、`DeferXWorkerUnitTest` 20/20、MySQL 5.7.44 7/7 13.433s、PostgreSQL 15.20 7/7 5.592s；全仓 L1 `mvn clean test -B` 117/117，字节码 `major version: 61`）

## 明确未验证

- Redis 路径下的 C1 消费
- 发布/回滚检查的自动化门禁（AC2 不要求 Starter 实现）
- `#9` C2 失败回写策略与退避细节（不在 `#19` 评审范围内）
- V1 整体验收
