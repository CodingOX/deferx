# C1 切片 2 GREEN · Worker 领取后按 business_key 复核

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=DeferXWorkerUnitTest`
- 退出码：0
- 用例：`DeferXWorkerUnitTest` 8/8，time 2.088s
- 实现：锁定行选出 `business_key`，`executeClaimed` 走四参 `decode(payload, eventClass, keyDescriptor, businessKey)`；不一致抛 `IllegalStateException` 且不进入监听
- 日志证据：`事件业务标识与任务行 business_key 不一致: persisted=10002, decoded=10001`
- 对照 RED：`docs/reviews/artifacts/2026-12-24-c1-slice2-red/`
