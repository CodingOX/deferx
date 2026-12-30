# Domain Docs

本仓库采用 **single-context** 领域文档布局。工程类 Skill 在探查、设计、拆分工单和实施时，统一按以下规则消费领域文档。

## 探查前读取

- 根目录 [GLOSSARY.md](../../GLOSSARY.md)：领域术语、定义及 `_Avoid_` 条目。
- [docs/adr/](../adr/)：阅读与本次工作相关的架构决策，不必逐份通读无关 ADR。
- [docs/specs/](../specs/)：实施与验收契约；V1 Worker 以 [Worker 规格](../specs/2026-12-23-deferx-v1-worker.md) 为准。
- 按需阅读 [V1 技术设计](../2026-12-22-v1-design.md) 了解问题陈述与接入示例；实现以 ADR / specs / DDL 为准。
- [docs/sql/](../sql/) 是双库 DDL 的真相源；旧评审按需追溯 [v0.2.0 归档](https://github.com/CodingOX/deferx/tree/v0.2.0/docs/reviews)，不作为当前契约。遵守根目录 [AGENTS.md](../../AGENTS.md) 的真相源与修改红线。

若领域文档尚不存在，可继续工作，不因缺失而提前创建空文档；`/domain-modeling` 在术语或决策真正收敛时维护它们。已明确为权威实现契约的文档缺失时，不得凭猜测补齐实现契约。

## 文件布局

```text
/
├── GLOSSARY.md              # 全仓统一领域术语
└── docs/
    ├── 2026-12-22-v1-design.md  # V1 叙事总览；实现以 ADR / specs / DDL 为准
    ├── adr/                     # 全仓架构决策
    ├── specs/                   # 实施与验收规格
    └── sql/                     # 双库 DDL
```

不引入 `GLOSSARY-MAP.md` 或按 Maven 模块拆分独立术语表；模块边界不等于领域上下文边界。

## 使用统一领域语言

在工单标题、重构建议、排查假设、代码及测试命名中，使用 `GLOSSARY.md` 中的术语，避免使用术语表明确排除的近义词。

如果需要的概念尚未收录，先判断是否误引入了项目不使用的概念；如果确实存在术语缺口，则交由 `/domain-modeling` 收敛并维护。

## ADR 冲突与验收证据

- 输出与已有 ADR 冲突时，明确指出 ADR 编号、冲突内容及原因；对于已确认的 ADR，不擅自修改或重新开启决策。
- Spec、ADR、DDL 或现有实现之间存在契约冲突时，停止相关实施并向用户报告，不自行发明折中契约。
- 区分「已确认」「讨论中」「待工程/实库验证」；设计确认不等于工程测试、数据库或 Redis 实测通过。
