# DeferX V1 · #12 终态分批清理核验记录

2026-12-24 · 对应 GitHub Issue `#12`。本文只记录本机容器实测，不替代规格，不宣称 V1 整体通过，**不替代独立评审**。

## 结论

终态分批清理已在 MySQL 5.7.44 与 PostgreSQL 15.20 实测：独立于 Worker 开关、按终态保留期与 DB 截止时间分批删除、`never` 跳过 FAILED、活跃行保留、批次内部上限 32 / 单轮 256、删除复核状态与 cutoff、`EXPLAIN` 走 `idx_deferx_task_finished`、`finished_at` 随终态提交原子写入。

JDK 17.0.15。命令模板：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=<TestClass>
```

L1：`DeferXWorkerAndRedisConfigTest` 8/8（含非法 `failed-retention` / 零时长启动失败）。

容器 GREEN 原件：[artifacts/2026-12-24-issue12-cleanup-green/](artifacts/2026-12-24-issue12-cleanup-green/)。

| 方言 | suite | EXPLAIN |
| --- | --- | --- |
| MySQL 5.7.44 | 12.479s | 使用 `idx_deferx_task_finished` |
| PostgreSQL 15.20 | 4.867s | `Index Only Scan using idx_deferx_task_finished` |

清理验证用夹具终态行推进，**不依赖 `#9` C2 重试路径**。

## 过程说明（TDD 偏离）

工单要求逐片留 RED 原件。本轮容器用例在生产代码落地后**首跑即绿**（MySQL 4/4、PostgreSQL 夹具修好后 4/4），没有独立的产品行为 RED。PostgreSQL 第一次失败是夹具未满足 `ck_deferx_task_lease`（MySQL 5.7 不强制 CHECK），已改夹具而非生产代码。L1 非法配置曾走过红→绿，未单独归档 RED XML。

## 明确未验证

- `#9` C2 监听失败 / 额度耗尽写入 FAILED 后再清理（本轮用夹具 FAILED 行）
- 清理对领取路径的锁等待 / 连接池影响（不承诺时延）
- 独立评审
- V1 整体验收
