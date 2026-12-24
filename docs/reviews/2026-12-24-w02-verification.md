# DeferX V1 · W-02 核验记录

2026-12-24 · 对应 GitHub Issue `#6`「[V1 05] W-02：等锁跨租期，旧领取不能续回」。本文只记录本机容器实测与实现边界，不替代 Worker 规格，不宣称 V1 整体通过，**不替代独立评审**。

## 结论

W-02 三条验收在 MySQL 5.7.44 与 PostgreSQL 15.20 **纯 DB** 路径均有逐切片 RED → GREEN 原件。实现要点：

- 执行期独立续租：取得行锁后再采 DB 时间；已过期则拒绝，不改 `lease_until` / `claim_token` / `attempts`。
- 独立过期恢复循环：有额度则不改 `attempts`、按 DB 时间退避回 `PENDING`；额度耗尽走终态失败。
- 恢复 UPDATE 同时匹配 `claim_token` 与 `lease_until <= dbNow`，旧快照不能覆盖已续租或已换 token 的行。

独立评审提出 3 项 P1 / 3 项 P2，本会话已逐条裁定并落地（见下表）。W02-05 等待过期窗口时续租可能再触发一次，终态断言对比**恢复前后当前行**，不对比第一次续租快照。

## 切片证据（JDK 17.0.15）

| 切片 | 验收 | RED 归档 | GREEN 归档 |
| --- | --- | --- | --- |
| 1 跨租约续租拒绝 | AC1：等锁跨过旧租约后明确拒绝，租约原文不变 | [slice1-red](artifacts/2026-12-24-w02-slice1-red/) | [slice1-green](artifacts/2026-12-24-w02-slice1-green/) |
| 2 过期恢复 | AC2：不改 attempts、退避回 PENDING；B 再领换 token；旧 token 迟到回写失败 | [slice2-red](artifacts/2026-12-24-w02-slice2-red/) | [slice2-green](artifacts/2026-12-24-w02-slice2-green/) |
| 3 到期前续租 vs 旧快照 | AC3：到期前续租成功；旧快照恢复影响行数 0 | [slice3-red](artifacts/2026-12-24-w02-slice3-red/) | [slice3-green](artifacts/2026-12-24-w02-slice3-green/) |

命令模板：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=<TestClass>
```

镜像：

- `mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb`（`linux/amd64`）
- `postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd`（`linux/arm64`）

MySQL 锁等待探针必须用 PROCESSLIST（`COMMAND=Query` 且 INFO 含 `deferx_task`/`FOR UPDATE`），不能只靠 `innodb_lock_waits`。双副本监听闸门必须放在业务表 UPDATE 之前。

## 独立评审裁定

| ID | 严重度 | 裁定 |
| --- | --- | --- |
| W02-01 | P1 | 同意。续租执行池按 `concurrency` 分配；L1 `DeferXWorkerUnitTest` 证明邻居不被单任务等锁拖垮 |
| W02-02 | P1 | 同意登记提前到 decode 之前；清理仍用 `remove(taskId, 本轮 claimed)`，不引入复合键 |
| W02-03 | P1 | **不同意**。不为 AC1 新增公开/内部观测 API；证据仍是等锁跨过到期线后租约原文不变 |
| W02-04 | P2 | 同意。等 A 迟到回写返回（或超时）后再断言 B 终态 |
| W02-05 | P2 | 同意窗口轮询；断言改为对比恢复前后当前行 |
| W02-06 | P2 | 同意。切片 3 MySQL GREEN 摘要按原始 XML 纠正，原件不动 |

## 明确未验证

- W-03（`#7`）已另文记录，见 [W-03 核验记录](./2026-12-24-w03-verification.md)；R-01～R-04（`#15`）已另文记录，见 [R-01～R-04 核验记录](./2026-12-24-w01-r01-r04-verification.md)
- Redis 路径下的 W-02（本票纯 DB）
- JDBC 锁等待「有限时限」作为独立验收项：切片 1 控制持锁短于有效等待时限，未单独造「等锁超时」反例；PostgreSQL 容器日志曾出现 `lock_timeout=0`（无限等待）的会话观察，**不得写成已验证有限锁时限**
- 连接获取超时、提交结果未知、失败退避配置矩阵（C2）
