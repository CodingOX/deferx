# DeferX V1 · C2 普通失败重试与最终失败核验记录

2026-12-24 · 对应 GitHub Issue `#9`「[V1 08] 普通失败重试与最终失败（C2）」。本文只记录本机容器实测与实现边界，不替代 Worker 规格，不宣称 V1 整体通过，**不替代独立评审**。历史核验对应 `e9ff96c`；下文只描述当轮证据。

## 结论

MySQL 5.7.44 与 PostgreSQL 15.20 **纯 DB** 切片验证了下列同配置路径，不能单凭本轮证明跨副本改配置后的裁决。后续对照见 [#21 核验记录](2026-12-24-issue21-c2-verification.md)。切片 1～8 都有行为 RED 记录；切片 8 的 PostgreSQL RED 仅有 Surefire TXT，缺当轮 JUnit XML，不能算完整归档。切片 9 首次行为跑即为 GREEN（见下「切片 9 无独立 RED」）。

1. 普通失败按当前监听 `initialBackoff=20s` 回写 `PENDING`，退避到期后第二次领取成功；`executionId` 稳定、`claim_token` 每轮更换；终态 `SUCCESS` 释放活跃键，按任务 ID 调用 `find(taskId)` 查不到活跃快照，未按事件类型和业务标识查询。
2. 切片 2、3 在原租约有效期内因额度耗尽或显式不可重试写 `FAILED`；切片 8 从已过期的 `PROCESSING` 行恢复，创建上限为 1，过期后才写 `FAILED`。三者均有 `last_error`、释放活跃键、不追加额度；并未遍历所有脱敏与截断边界。
3. 无路由 / 坏数据解码失败不进入监听：领取失败与过期恢复分别走全局 10s 或当前监听 20s 退避，并写入原因（`ROUTE:missing` / `DECODE:IllegalStateException` / `LEASE:expired`）。

原切片记录写作时尚未独立评审或冻结。后续见 [#20 六项复评](2026-12-24-issue20-c2-rereview.md) 和 [#9 双库配置补证与历史例外](2026-12-24-issue9-c2-acceptance.md)。

## 切片证据（JDK 17.0.15）

| 切片 | 验收 | RED 归档 | GREEN 归档 |
| --- | --- | --- | --- |
| 1 普通失败回写 PENDING | 监听 20s 退避、attempts=1、快照可见 | [slice1-red](artifacts/2026-12-24-c2-slice1-red/) | [slice1-green](artifacts/2026-12-24-c2-slice1-green/) |
| 2 创建上限 1 直接 FAILED | 不追加额度、释放活跃键 | [slice2-red](artifacts/2026-12-24-c2-slice2-red/) | [slice2-green](artifacts/2026-12-24-c2-slice2-green/) |
| 3 显式不可重试 | 额度未耗尽也 FAILED | [slice3-red](artifacts/2026-12-24-c2-slice3-red/) | [slice3-green](artifacts/2026-12-24-c2-slice3-green/) |
| 4 无路由领取 | 全局 10s、`ROUTE:missing`、不进监听 | [slice4-red](artifacts/2026-12-24-c2-slice4-red/) | [slice4-green](artifacts/2026-12-24-c2-slice4-green/) |
| 5 解码失败 | 监听 20s、`DECODE:IllegalStateException`、不进监听 | [slice5-red](artifacts/2026-12-24-c2-slice5-red/) | [slice5-green](artifacts/2026-12-24-c2-slice5-green/) |
| 6 无路由过期恢复 | 全局 10s、`ROUTE:missing`、不进监听 | [slice6-red](artifacts/2026-12-24-c2-slice6-red/) | [slice6-green](artifacts/2026-12-24-c2-slice6-green/) |
| 7 有路由过期恢复 | 监听 20s、`LEASE:expired`、不进监听 | [slice7-red](artifacts/2026-12-24-c2-slice7-red/) | [slice7-green](artifacts/2026-12-24-c2-slice7-green/) |
| 8 创建上限 1 过期恢复 FAILED | `LEASE:expired`、释放活跃键 | [slice8-red](artifacts/2026-12-24-c2-slice8-red/) | [slice8-green](artifacts/2026-12-24-c2-slice8-green/) |
| 9 失败后重试成功 | executionId 稳定、token 更换、execute_at 冻结 | **无独立 RED**（见下） | [slice9-green](artifacts/2026-12-24-c2-slice9-green/) |

命令模板：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=<TestClass>
```

镜像：

- `mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb`（`linux/amd64`）
- `postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd`（`linux/arm64`）

切片 9 GREEN XML（原件为准）：MySQL suite `time=32.37` / testcase `20.909`；PostgreSQL suite `time=24.69` / testcase `20.787`。用例 `shouldSucceedOnRetryWithStableExecutionIdAndFrozenExecuteAt`。

## 切片 9 无独立 RED

切片 9 在编译修正 `RawTask` 访问器后，MySQL / PostgreSQL 首次行为跑均为 GREEN。未伪造 RED 归档。原因：W-01 已有 `SUCCESS` 回写，切片 1 已有普通失败 `PENDING` 回写；本切片验证的是二者组合加上 `executionId` / 新 `claim_token` / 扫描窗口内 `execute_at` 冻结。这是组合行为验证，不是新写回路径从零实现。

## 明确未验证

- Redis 路径下的 C2（属 `#10` 故障矩阵，本工单纯 DB）
- 连续耗尽监听上限 5 次（用创建上限 1 覆盖「耗尽」语义，未跑 5×20s）
- 运行中热改监听 `initialBackoff` 后再断言已写入的 `execute_at`（注解无法热改；切片 9 只证明扫描窗口 1s 内列值不变）
- 独立评审 / 冻结 SHA / git commit / 关票
