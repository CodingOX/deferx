# DeferX V1 · #11 C1 事件兼容发布核验记录

2026-12-24 · 对应 GitHub Issue `#11`。本文只记录本机 L1 与双库容器实测，不替代规格，不宣称 V1 整体通过，**不替代独立评审**。

## 结论

C1 消费端按任务行 `business_key` 复核事件标识已落地，并在 MySQL 5.7.44 / PostgreSQL 15.20 实测：

- 解码后的键与任务行一致时进入监听并写 SUCCESS
- 不一致时不进入监听
- 同键活跃任务第二次 `schedule` 抛 `AlreadyExists`，`find` 按键定位到同一执行标识
- 旧 JSON 缺新增可选字段时仍可消费（Jackson 默认忽略未知缺字段）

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

## 明确未验证

- Redis 路径下的 C1 消费
- 发布/回滚检查的自动化门禁（AC2 不要求 Starter 实现）
- 键不一致后的 C2 失败回写 / 额度耗尽
- 独立评审
- V1 整体验收
