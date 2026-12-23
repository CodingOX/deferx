# DeferX V1：Java 17 兼容性核验

2026-12-23 · 技术核验与建议，非 Starter 全量兼容性声明。

## 已确认的兼容目标

Java 17、Spring Boot 3.0.x 起的 3.x，见 [ADR-0008](../adr/0008-java-baseline-and-task-identity.md)。以下原始验证范围不变。

三个 Maven 模块统一使用 `maven.compiler.release=17`，按 Spring Boot 3.0 已有的公开 API 设计，复用接入方 Boot 依赖管理。JDK 21 可用于开发或运行较新的 Boot 版本，但不引入 Java 21 独有 API、虚拟线程或额外兼容分支。有界业务执行池和独立续租调度器可用 Java 17 标准线程池实现。JDK 版本与 Boot 小版本仍应按官方兼容范围组合。

核对各线官方最低要求均为 Java 17：[3.0.0](https://docs.spring.io/spring-boot/docs/3.0.0/reference/html/getting-started.html)、[3.1.0](https://docs.spring.io/spring-boot/docs/3.1.0/reference/html/getting-started.html)、[3.2.0](https://docs.spring.io/spring-boot/docs/3.2.0/reference/html/getting-started.html)、[3.3](https://docs.spring.io/spring-boot/3.3/system-requirements.html)、[3.4](https://docs.spring.io/spring-boot/3.4/system-requirements.html)、[3.5](https://docs.spring.io/spring-boot/3.5/system-requirements.html)。最低要求不等于各线仍处于维护期，也不代表任意组合均已实测。

## 本机实测

使用 Temurin 17.0.15，按 Boot 3.0.1 的依赖版本用 `javac --release 17` 编译一次。依次更换 Spring Boot / Spring Framework / Micrometer 运行时版本，运行同一份 class。通过非 Web SpringApplication 启动仅含一个 UUID Bean 的上下文，调用 [uuid-creator 6.1.1](https://github.com/f4b6a3/uuid-creator/blob/uuid-creator-6.1.1/README.md) 的 `UuidCreator.getTimeOrderedEpoch()`，检查上下文、Java 主版本、UUID 版本和变体，再关闭上下文。候选库只用于临时验证，未加入项目依赖。

原始输出：

```text
compiled against Boot 3.0.1 class major 61
Java=17.0.15 Boot=3.0.1 context=true uuid.version=7 variant=2
exit= 0
Java=17.0.15 Boot=3.5.16 context=true uuid.version=7 variant=2
exit= 0
Java=17.0.15 Boot=3.3.13 context=true uuid.version=7 variant=2
exit= 0
Java=17.0.15 Boot=3.4.13 context=true uuid.version=7 variant=2
exit= 0
temp cleaned: True
```

本次未运行 Boot 3.1 和 3.2；未验证 UUID 单调性、自动配置、JDBC、Redis 或真实任务链路。当前尚无 Starter 工程。后续优先在 Java 17 + Boot 3.0.x、Java 17 + Boot 3.5.x 和 Java 21 + Boot 3.5.x 上做真实接入验收，发布前再覆盖中间小版本线。
