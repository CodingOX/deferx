# C1 切片 2 RED · Worker 领取后未按 business_key 复核

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=DeferXWorkerUnitTest#shouldNotEnterListenerWhenDecodedKeyDoesNotMatchPersistedBusinessKey`
- 退出码：1
- 用例：`DeferXWorkerUnitTest` 1 test / 1 failure，time 0.207s
- 命中：`shouldNotEnterListenerWhenDecodedKeyDoesNotMatchPersistedBusinessKey` —— JSON 键 `10001` 与任务行 `business_key` 不一致时监听仍被进入
- 原因：`executeClaimed` 仍走两参 `decode(payload, eventClass)`，未带入任务行标识
- 本目录 XML 为 GREEN 前另存的原始失败报告
