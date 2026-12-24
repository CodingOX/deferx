# #9 · C2 双库补证与历史例外（2026-12-24）

**裁定边界**：本阶段只补测试与证据，不改生产、DDL 或已批准的 ADR。基线 `33e6aea`，最终测试源码 `d7adba5`。复用创建端和执行端 Spring 上下文，按序切换同一数据库，不表示并发滚动发布。仅纯 DB，未测 Redis、全仓或远端 CI。

## 验收映射

1. 普通失败后成功、不可重试、额度耗尽，以及无路由和解码失败，分别检查持久化结果与不应调用监听的分支。详见[原九切片](2026-12-24-c2-verification.md)、[复评](2026-12-24-issue20-c2-rereview.md)与本次独立回归。首次领取和过期恢复为不同样本。
2. [Worker C2](../specs/2026-12-23-deferx-v1-worker.md)：创建额度 5、退避 60s；裁决端额度 1、有路由时监听 20s、无路由时全局 10s。每条回退保留首次领取、上限 5，独立连接核对同一行 `execute_at - updated_at`，而非 JVM 时间窗口。再切回 60s 暂停消费，对同一个 UUID 复核公开快照和原行（状态、摘要、额度、次数、执行时间），不是只改额度。反向 1→5 分别验证普通失败和预置过期首次领取直接 FAILED，清掉活跃键；未模拟进程崩溃。
3. 失败后成功由两库 OrdinaryFailureThenSuccess 用例核验：真实 Spring 代理、两轮监听记录、稳定 executionId、更换 claim_token；监听进入/放行与独立 DB 读分开，终态以提交结果为准。XML 证明命中与结果，调用序列细节由冻结源码里的断言约束，不声称 XML 打印了所有监听快照。

无路由验证刻意区分两条路径。恢复样本先核实已过期 PROCESSING，恢复后核读并切回 60s，再用公开取消接口隔离；首次领取样本由测试事务管理器先执行真实提交，再用独立连接读取 PROCESSING 和非空令牌，回写必须早于原租约截止。两者都要求 ROUTE:missing、未入监听。观察器只用于此领取样本，不在生产插桩。

## 分轮记录

- switch-initial：工具超时中断，退出码未知，不判定。switch：另跑四例通过；regression：Maven 输出 BUILD SUCCESS、20 份 XML 共 24 例，外层脚本记录 exit=127，不能记为退出 0。这三次均非终版，不合并计数。
- 首轮评审指出仅看 PENDING 不足以区分领取/恢复、同库恢复行可能再到期。补入提交后观察、先取消已核验样本、缩短领取等待、加固冻结断言。probe：只跑双库无路由两例，独立退出 0，不替代完整定向回归。
- [final](artifacts/2026-12-24-issue9-c2-acceptance/publish/final/)：双库 20 份 XML、24 例，0 失败/错误/跳过，退出 0，BUILD SUCCESS。其中跨副本 **4/4**，含反向过期两库；OrdinaryFailureThenSuccess 两库各跑一次。测试启动前以基线加测试差异记录 SHA，运行中形成 d7adba5，结束后散列复核一致。Maven 命令也列了 Worker 单测，但容器 profile 只选 container 标签，未在这一轮运行单测。
- [unit](artifacts/2026-12-24-issue9-c2-acceptance/publish/unit/)：独立去掉容器 profile，仅跑 DeferXWorkerUnitTest，1 份 XML、10 例，0 失败/错误/跳过，退出 0，BUILD SUCCESS。不是与 final 同次的 34 例。
- 初评与冻结评审只认可自己已见的轮次。复核未发现 P0/P1；公开查询切回后只断言执行时间，更多字段通过原行核实。首次领取未另加“年份不是过期夹具”断言，以真实提交读、任务隔离和租约内回写区分。两者不作为新增生产缺陷。
- 例：PostgreSQL 有路由行 13:00:39.736Z → 13:00:59.736Z；MySQL 无路由领取 13:01:23.595Z → 13:01:33.595Z。双库 8 行分别按任务标识重读冻结时间；执行时间不变，不主张期间完全没有 SQL 写操作。

### 证据来源复核

独立评审指出 final/base.txt 不是 d7adba5，且发布副本不是未删节 XML。保留原始基线。主代理用 `git diff --no-ext-diff 33e6aea d7adba5` 与运行前 final/test.diff 做逐字节 cmp，一致，SHA-256 为 `a4a644ccd22eef2b59be808f12764a40f8b1c6d251f387df8e277f05ee1d09e6`。再从 d7adba5 提取两份测试源码和 Worker 比对运行前后散列，一致；这证明源码内容对应，不是从 d7adba5 干净检出后启动。没有对编译产物做同字节声明。Reviewer 独立核对原始 XML、Maven 与归档计数，主代理另按行重做 DEBUG 筛选与副本逐字节比较。保留输出里原有的四处 Docker 提示行尾空格。

在归档目录运行 `shasum -a 256 -c files.sha256`、`python3 verify.py`；按本地原件清单核验时需另持有原件。脚本核验 probe、final、unit，早期轮次不替代最终轮次。

## 历史约束与处置

- [切片 8 RED](artifacts/2026-12-24-c2-slice8-red/)：PostgreSQL 原 TXT 命中等待 FAILED 超时，最后状态 1、次数 1、上限 1、错误为空、活跃键仍在。保留此失败，缺当轮 JUnit XML，未从 TXT 构造 XML。MySQL RED、双库 GREEN 各按原件判读。
- [切片 9](artifacts/2026-12-24-c2-slice9-green/)：已有 SUCCESS 回写，首次行为跑绿。无独立 RED，不反改生产制造失败。本次配置扩展同属对已实现行为补覆盖，非新的生产修复；历史 C2-01 重放不能替代两片证据。
- [#9](https://github.com/CodingOX/deferx/issues/9) 与 Worker 规格第 57–58 行要求原始分轮证据。未找到原件不等于证明已销毁。上述两项建议逐项登记例外，未获明确裁定前不宣称流程达标，不关闭 #9。

## 复核入口

[归档](artifacts/2026-12-24-issue9-c2-acceptance/publish/) 内各轮 run.txt、源码散列、摘要和报告独立保存。原始日志及 XML 本机分轮另存；Git 副本去除容器调试行避免传播凭据，原件摘要见 raw.sha256，不能从副本反推原始字节。未采集到的历史日志不补写。查看原始运行参数请读 run.txt 首行，不直接执行归档脚本中的文本命令。
