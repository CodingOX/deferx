# Maven 坐标与 Java 基础包名

2026-12-23 · 已确认。落实 [ADR-0016](./0016-deferx-naming.md) 中留待确定发布主体的 `groupId` 与完整包名。

- **Maven 坐标**：`groupId` 为 `io.github.codingox`。三个模块沿用 ADR-0016 的名称与职责：`deferx-core`、`deferx-spring-boot-autoconfigure`、`deferx-spring-boot-starter`，制品坐标形如 `io.github.codingox:deferx-spring-boot-starter`。
- **Java 基础包名**：`io.github.codingox.deferx`，与 `groupId` 对齐；模块内部的分层子包在工程骨架落地时确定，不新增额外的命名段。
- **不变项**：配置前缀 `deferx.*`、环境变量前缀 `DEFERX_`、表名 `deferx_task`、索引与约束命名、公开 API 类型名均按 ADR-0016 保持不变；本决策只补全 `groupId` 与完整包名，不改变 V1 调度语义。
- **状态**：仓库尚无 `pom.xml` 与源码，上述坐标是后续工程骨架与发布的唯一约定；发布主体变更时同步更新本 ADR 与所有 `pom.xml`。
