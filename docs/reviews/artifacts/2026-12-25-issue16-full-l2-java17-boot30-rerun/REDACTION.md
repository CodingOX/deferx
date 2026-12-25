# 脱敏说明（2026-12-25-issue16-full-l2-java17-boot30-rerun）

按 `#9` 归档先例，本目录保留的 Git 副本已剥离或脱敏宿主机容器调试与凭据相关字段；
未脱敏原件的 SHA-256 摘要见同目录 [`raw.sha256`](raw.sha256)（原件已备份至仓库外 scratch 目录，不能从 Git 副本反推原始字节）。

## 脱敏规则

1. 整行剥离：`http.wire`、`http-outgoing-`、`http.headers`、`org.apache.hc.client5.http.*`、`DEBUG (org.testcontainers.shaded.)?com.github.dockerjava.*`、`ENV:MYSQL_PASSWORD` / `ENV:MYSQL_ROOT_PASSWORD` / `ENV:POSTGRES_PASSWORD`、`MYSQL_PASSWORD` / `MYSQL_ROOT_PASSWORD` / `POSTGRES_PASSWORD`、`mem0-server`、`renderd`、`NATS.io`（XML `<![CDATA[...]]>` 边界标签完整保留）。
2. 值替换：将 `dataSourceProperties` 与 `tc.docker.io` JDBC 调试行中的 `password=<value>` 替换为 `password=[REDACTED]`。
3. 保留内容：全部 XML 结构、`<testsuite>` 计数、版本信息、异常栈、业务断言与观察输出均保持原样。

## 处理明细

| 文件 | 剥离行数 | 密码值替换次数 | XML 校验 |
| --- | ---: | ---: | --- |
| `maven-output.txt` | 1180 | 1 | - |
| `xml/TEST-io.github.codingox.deferx.scheduler.PostgresIssue13TimeoutAndClassificationContainerTest.xml` | 1180 | 1 | OK (3/0/0/0) |
