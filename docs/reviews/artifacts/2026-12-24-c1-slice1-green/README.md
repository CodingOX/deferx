# C1 切片 1 GREEN · 消费端 business_key 复核

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=DeferXEventCodecC1Test`
- 退出码：0
- 用例：`DeferXEventCodecC1Test` 9/9，time 0.154s
- 实现：`DeferXEventCodec.decode(payload, eventClass, keyDescriptor, persistedBusinessKey)` 先校验 JSON 标识非 null，再与任务行精确比较
- 对照 RED：`docs/reviews/artifacts/2026-12-24-c1-slice1-red/`（`shouldRejectDecodedKeyThatDoesNotMatchPersistedBusinessKey`）
