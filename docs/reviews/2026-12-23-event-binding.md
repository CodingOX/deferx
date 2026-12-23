# DeferX V1 · 事件序列化、监听注册与自动装配契约

2026-12-23 · A–C 已确认，见 [ADR-0011](../adr/0011-event-binding-and-configuration.md)。不变更 [Java API 契约](./2026-12-23-java-api.md)。依据：[事件身份与兼容](../adr/0006-persistent-identity-retry-and-recovery.md)、[Redis 可选依赖](../adr/0009-optional-redis-and-failure-policy.md)。

## A · 持久化 JSON 不跟随 HTTP 配置

订单 10001 的任务可能在几个版本之后才被领取。若写入方按 Web 命名规则输出 `order_id`，读取方只认识 `orderId`，忽略未知字段时，基本类型可能被补成 0。能读出对象不代表读到了原订单。

- 在自动配置模块内使用私有 Jackson 2 编解码器，不发布成通用 `ObjectMapper` Bean，不修改或复制业务 Web mapper。版本跟随 Boot 依赖管理。显式注册 Java 时间模块，时间用 ISO-8601 文本；不按类路径自动发现业务模块，不写入 Java 类名。只按已注册的 `event_type` 映射到具体事件类型。
- 允许未知字段和缺失的新增可选字段；业务标识不同：声明了 `@DeferXKey` 就必须存在且非 null。写入时确认标识可按持久化名称保存；读取时先验证原始 JSON 中对应属性存在且非 null，再按契约将还原后的标识编码，与任务行的 `business_key` 精确比较。不能只判断是否为 0，合法的整数 0 和空字符串仍有效。无标识事件跳过这一步。其他必填业务字段由事件构造或业务校验保证。
- 同一事件名的业务标识声明及语义须跨版本稳定。即使 JSON 不变，增删或更换 `@DeferXKey`、改变标识类型、组合含义或编码也属于破坏性变更。发布和回滚均按 [ADR-0018](../adr/0018-event-key-and-retry-evolution.md) 隔离不兼容版本。
- 生产端编码失败不写任务并向调用方抛错。消费端解码失败、标识不符或找不到路由时不调用监听方法，沿用已领取次数和有界重试，记录脱敏原因，不另建状态。无路由且仍有领取额度时用当前副本全局退避；路由存在时仍按该监听的有效策略计算。代价是坏数据可能耗尽尝试；滚动发布新事件仍应先让所有 Worker 认识新类型，再开启生产。
- 代价：依赖 Web 自定义转换的 DTO 不能假设原样可用。优先定义简单事件；不要求业务为了标识必填再写一套 Jackson 注解。Starter 自动校验逻辑尚未实现。

## B · 从监听方法注册，通过实际 Spring Bean 调用

1. 在 Worker 首次领取前，从 Spring 管理的监听 Bean 的目标类型发现方法，校验 [同步签名、唯一名称、业务标识与重试配置](./2026-12-23-java-api.md)。从同一份注册信息建立事件类到写入元数据、持久化名称到监听入口的映射。不扫描所有依赖包中的事件类；未注册的事件在调度调用时拒绝，不保证启动时发现从未使用的孤立事件类。
2. 对实际 Bean 检查方法是否可调用；保存 Bean 引用或名称和可调用方法。调用走 Spring 代理，不解包后反射调用目标对象。JDK 动态代理未暴露的实现类方法应在注册阶段报错，提示暴露接口方法或调整代理；不自动修改全局代理模式。异步入口不支持。反射包装异常须还原业务原因，避免不可重试异常被误当普通异常。
3. 正常返回后再确认执行结果。监听方法自身若声明事务，监听事务和领取短事务彼此独立。实际代理能否应用事务通知仍需真实事务测试。

## C · 引入 Starter 即装配，数据源选择不靠猜测

- 使用 Boot 3 的 `AutoConfiguration.imports`，不增加业务启动注解。先判定 [DeferX 全局开关](./2026-12-23-java-api.md#全局禁用时的调用)；仅启用分支按 JDBC 资源、注册与校验、启动 Worker 的顺序装配。复用已有数据源和匹配的本地事务管理器；无法确定一组明确匹配的资源时启动报错，列出候选 Bean 名称。不建第二套连接池或暗中切换事务管理器。
- V1 只支持一组可明确选择的资源，不做动态多库路由。不能仅凭两个独立的首选 Bean 就认定二者连接同一数据源。缺表、方言不支持等情况给出明确的初始化错误，不自动执行 DDL。
- Redis 条件独立隔离；关闭时无需 Redis 类或连接。显式开启时仍按 ADR-0009 检查依赖和工厂，不能因为条件装配跳过就静默降级。

## 最小探针及证据边界

JDK 17，Spring Framework 6.0.3，Boot 3.0.1，Jackson 2.14.1。本地临时 Java 探针，不是 Starter 源码或验收测试。第一次直接以 Java 源文件模式运行，JSON 部分完成，代理创建因类加载器不可见失败；改用 `javac --release 17` 后以普通 classpath 运行，代理和条件装配通过。再增加必填属性对照，以下为这次完整运行的原始输出（退出码 0）。

```text
Java=17.0.15 Jackson=2.14.1
stable={"orderId":10001} web={"order_id":10001} web->stable=Old[orderId=0]
old->new=Next[orderId=10001, channel=null] new->old=Old[orderId=10001] Instant="1970-01-01T00:00:00.123Z"
{"order_id":10001} -> MismatchedInputException
{"orderId":null} -> MismatchedInputException
{"orderId":10001} -> Required[orderId=10001]
jdkProxy=true adviceCalls=1
nonInterfaceMethod=IllegalStateException
Boot=3.0.1 base=true redis=false
temp cleaned: True
```

- 旧、新 record 仅相差可选 `channel`，两端均忽略未知字段。错名样本使用独立的蛇形命名写入端。必填对照使用 record 构造参数的 `@JsonProperty(required=true)` 与 `FAIL_ON_NULL_FOR_PRIMITIVES`，不是已经实现了 `@DeferXKey` 校验。
- 代理探针使用 `ProxyFactory`、计数拦截器、`AopUtils.selectInvocableMethod`；未实际启用事务。装配探针以 `@ImportAutoConfiguration` 显式导入两个示例配置，验证缺少 Redis 类时基础标记 Bean 存在、条件标记 Bean 不存在；未测 Starter 自动发现、连接工厂选择或重连。
- 下一步验收：真实双库事务提交与回滚、同键竞争、代理内事务、必填与可选字段演进、缺失监听、缺依赖显式开启及无 Redis 的默认启动。尚未实现或运行这些验收场景。

参考：[Spring 代理机制](https://docs.spring.io/spring-framework/reference/core/aop/proxying.html) · [Spring 6.0.3 AopUtils](https://github.com/spring-projects/spring-framework/blob/v6.0.3/spring-aop/src/main/java/org/springframework/aop/support/AopUtils.java) · [Jackson 2.14.1 反序列化选项](https://github.com/FasterXML/jackson-databind/blob/jackson-databind-2.14.1/src/main/java/com/fasterxml/jackson/databind/DeserializationFeature.java) · [Boot 3.0.1 自动配置](https://docs.spring.io/spring-boot/docs/3.0.1/reference/html/features.html#features.developing-auto-configuration)
