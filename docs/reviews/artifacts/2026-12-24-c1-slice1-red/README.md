# C1 切片 1 RED · 消费端 business_key 复核

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=DeferXEventCodecC1Test`
- 退出码：1
- 用例：`DeferXEventCodecC1Test` 9 tests / 1 failure / 0 error，time 0.145s
- 命中：`shouldRejectDecodedKeyThatDoesNotMatchPersistedBusinessKey` —— 解码成功但 JSON 键 `10001` 与任务行 `business_key=10002` 不一致时未抛错
- 已绿（Jackson 既有行为，不是本片实现）：可选字段双向读、整数 0、空串、JSON 缺键/null、Web 蛇形命名、无键事件跳过
- 本目录 XML 为 GREEN 前另存的原始失败报告
