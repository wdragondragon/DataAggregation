# Transformer 原生执行链

## 运行顺序

```mermaid
flowchart LR
  reader[Reader] --> chain[按配置顺序执行 transformer 列表]
  chain --> buffer[发送缓冲区]
  buffer --> channel[MemoryChannel]
  channel --> validation[RecordGuard.validate]
  validation --> writer[Writer]
```

每个步骤只在发送端调用一次。调用方决定算子来源、顺序、等价合并、列号及授权规则，Core 仅使用有序列表。Writer 在获取已经转换的记录时执行可选校验。若校验抛出异常，当前记录不会交给 Writer。已被外部系统提交的写入无法通过该校验自动回滚。

### 原生作业配置

下例表示先去除首尾空格，再加密第 2 列。第二步的参数占位由集成方在内存中绑定。普通独立作业仍采用原有的 `name`、`parameter.columnIndex` 和 `parameter.paras`，无需配置回调。

```json
{
  "transformer": [
    {"name": "trim_spaces_str", "parameter": {"columnIndex": 1, "paras": []}},
    {
      "name": "aes_str",
      "failurePolicy": "FAIL_FAST",
      "parameter": {
        "columnIndex": 1,
        "paras": ["<运行时绑定>", "encrypt"],
        "context": {"blankValuePolicy": "TRANSFORM", "charset": "UTF-8"}
      }
    }
  ]
}
```

- `failurePolicy` 位于步骤顶层。缺省为 `COLLECT_DIRTY`，普通插件异常按原语义计脏并跳过该行。选择 `FAIL_FAST` 后，步骤异常会以不含原始内容的错误终止作业。未知策略在初始化时被拒绝。
- 插件返回 `null` 表示主动过滤，后续步骤不执行。该行计入过滤数与成功数。集成方可在 `afterStep` 拒绝不允许的过滤。
- 插件继续实现原始变参入口，需读取选项时重写带 `Map` 的 `evaluate`。使用 `TransformerExecutionOptions.from(context)` 读取 `blankValuePolicy=TRANSFORM`、`charset=UTF-8`、`shortValuePolicy=MASK`。这三个选项独立生效，由插件实现具体语义。默认跳过空白、使用平台默认字符集并关闭短值全遮蔽。
- `TransformerInvoker` 调用插件并恢复线程上下文类加载器。Groovy 脚本按执行实例编译和缓存。单个作业内只允许一个 `dx_groovy`。

### 扩展接口

批作业与流式容器均支持 `setTransformerRuntime(runtime)`、`setRecordGuard(guard)`、`addConsumerTransformer(transformer)`。附加算子可使用未被内置注册表占用的 `dx_` 名称。所有回调由调用方通过 Java 对象传入，作业 JSON 无法指定回调实现。

| 调用时点 | 接口与责任 |
|---|---|
| 当前插件会话内，编译前 | `TransformerRuntime.initialize()` 执行整次作业的准备工作。每个流式有界批次及每次重试各调用一次 |
| 生成每一步的位置参数后 | `bind(int ordinal, TransformerExecution step)` 校验步骤和绑定参数。序号从 0 开始。常规列算子的 `getFinalParas()[0]` 是列号，其余为插件参数，脚本使用原有独立约定 |
| 列表编译完成后 | `verify(int stepCount)` 校验步骤总数。空列表也会收到 0 |
| 执行各步前后 | `beforeStep(int ordinal, Record row)` 与 `afterStep(int ordinal, Record row)` 供行校验和计数使用。后一回调可以收到 `null` |
| Writer 取行时 | `RecordGuard.validate(Record row)` 仅做只读校验，返回值为 `void`。授权租约和字段容量由集成方复查 |

非作业调用方先建立 `PluginRuntimeSession`，再调用 `TransformerUtil.buildTransformerInfo(config, extraTransformers, runtime)`，并将同一运行对象设置到 `TransformerExchanger.setTransformerRuntime(runtime)`。不得将带运行参数的执行对象跨请求共享。原两参数重载和 `setFailOnDirty(boolean)` 仍可用。

### 失败、缓冲和重试

`TransformerRuntime.suppressDirtyRecords()` 默认关闭。开启后，整条链在每个输入行上复用一份隔离工作副本。前置步骤报错也会立即锁存作业失败。Reader 和 Writer 直接上报的脏行仅保留错误数量，不向普通日志收集器传递原行、异常或消息。普通作业保留逐步复制和原有脏数据统计。计时在每条记录的整条执行链前后采样。作业启动日志隐藏位置参数及脚本，带运行回调的作业跳过配置打印。

发送端按转换后的记录大小分批，默认上限为 1024 条或 8 MiB。超过通道容量的单行在发送前失败，避免队列永远等待空间。流式重试从原始批次的记录副本开始，成功完成有界作业后才提交消费位点。交付语义仍为至少一次，写入成功和位点提交之间有故障窗口。数据源在进入转换链之前的消息解析规则由各来源插件决定。

### 部署与复验

Core 与使用上下文选项的插件必须使用配套构建。升级前保留原版本制品和部署摘要。重新打包插件后，在测试环境核对 `transformer.json` 参数顺序、实际内容修订、已发布策略和运行结果。若回退，恢复相互匹配的 Core、插件、Worker 及有效策略版本。仅替换版本号无法验证运行兼容性。

在 DataAggregation 根目录使用 JDK 17。首次升级可先用 `-DskipTests install` 构建配套制品，再运行完整测试。这样可避免 Core 兼容测试从旧的本机构建目录加载与当前 SPI 不匹配的插件。Core 兼容用例需要已打包的 `aes_str` 和 `base64_str`，复测时应核对跳过数。

```shell
mvn -pl core,job-plugins/transformer/aes_str,job-plugins/transformer/base64_str,job-plugins/transformer/date_mask,job-plugins/transformer/string_cut,job-plugins/transformer/SHA256_str,job-plugins/transformer/MD5_str -am -DskipTests install
mvn -pl core test
mvn -pl core test -Dtest=FinalTransformationJobTest -Dtransformer.benchmark.rows=1000000 -DargLine=-Xmx512m
```

## 单链复测（2026-12-14）

使用 JDK 17.0.12 和 Maven 3.8.8 执行离线 `-pl core test`。45 模块联合构建中的 Core 通过 56 项，补充两作业并发用例后 Core 独立复测通过 57 项。失败、错误、跳过均为 0。首次运行加载了此前目录中调用旧版静态方法的 AES 包，双向加密兼容用例失败。使用本次源码重新打包并配套加载后，该用例通过。常规回归未开启可选的百万行基准。

| 测试类 | 数量 | 核对结果 |
|---|---:|---|
| [ConcurrentTransformerJobTest](src/test/java/com/jdragon/aggregation/core/job/ConcurrentTransformerJobTest.java) | 1 | 普通作业与受管作业交错发送，各 40 行。同一修订的 DES 插件按会话独立加载，分别验证密钥、空白策略、字符集及线程类加载器恢复。另在 windows-1252 和 UTF-8 下独立通过 |
| [TransformerFailurePolicyTest](src/test/java/com/jdragon/aggregation/core/job/TransformerFailurePolicyTest.java) | 7 | 两列按配置顺序完成四步变换。打包 AES 的通道入口采样与 JCE 单次运算一致，缩小容量后超限行立即失败。另覆盖发送异常被捕获、脏行保护、错误策略、入队后撤销校验 |
| [TransformerExecutionPlanTest](src/test/java/com/jdragon/aggregation/core/transformer/TransformerExecutionPlanTest.java) | 5 | 有序回调、受管链单次复制、类加载器恢复、过滤及拒绝、空链校验、参数绑定和初始化失败处理 |
| [StreamingJobContainerTest](src/test/java/com/jdragon/aggregation/core/streaming/job/StreamingJobContainerTest.java) | 8 | 重试重新初始化，输入副本未被修改，失败批次中止且未提交检查点 |
| [LegacyExternalJobCompatibilityTest](src/test/java/com/jdragon/aggregation/core/job/LegacyExternalJobCompatibilityTest.java) | 7 | 旧 JSON、Groovy、普通作业 AES 双向与 Base64、日志过滤、过滤和脏数据计数保持兼容 |

相较下方 47 项基线，新增失败策略专项 7 项、流式 1 项、有序链 1 项及双作业并发 1 项。通道采样和撤销验证使用内存插件及可控回调，实际授权时效由集成方的租约决定。

## 历史基线（M0–M9）

以下记录保留架构收敛前的实测环境和结果。旧实现的步骤分段与原计数仅用于对照。新代码的实际结果以本轮复测为准。

2026-12-14 在开发环境使用 JDK 17.0.12 和 Maven 3.8.8 完成单轮复测。测试在同一 JVM 内依次执行，每行五个合成字符串字段，均先对第一列执行 dx_substr。内存 Reader 发送记录，计数 Writer 检查首行结果和实际接收总量。各组接收 100 万行，最终步骤列表各准备一次。

| 最终算子 | 秒 | 行/秒 | 进程 CPU 秒 | GC 次数 / 毫秒 | 堆内存池峰值合计 MiB |
|---|---:|---:|---:|---:|---:|
| 无 | 0.56 | 1795279 | 1.41 | 5 / 6 | 158 |
| 单列覆盖脱敏 | 0.70 | 1432504 | 2.05 | 5 / 9 | 160 |
| 五列覆盖脱敏 | 1.31 | 765912 | 2.09 | 10 / 20 | 158 |
| 单列 AES | 3.09 | 324081 | 5.14 | 22 / 40 | 162 |
| 覆盖脱敏、AES、截取、SHA256、MD5 | 5.32 | 188133 | 6.78 | 38 / 69 | 164 |

该测试只反映 Core 实际作业、打包插件和内存通道的开销。各内存池峰值可能出现在不同时间。测试未包含数据库、Studio 授权、配置解密、网络或其他外部操作，也没有测量重构前基线，不能用来判断生产环境的回退率。

### 2026-12-14 追加回归

使用 JDK 17.0.12 和 Maven 3.8.8 离线安装 41 个模块，其中包括插件加载器、Core、consistencyreader 和全部 29 个 Transformer。首轮 107 项通过，包含 Core 42 项。补充跨作业隔离、脏数据、普通 AES、日志输出、重试和上下文用例后，单独重新安装 Core，最终 Core 47 项通过，按模块最新结果合计 112 项通过，跳过 0 项。两个外部执行器及依赖共 26 个模块离线编译成功。

| 用例 | 观察结果 |
|---|---|
| LegacyExternalJobCompatibilityTest | 7 项通过，覆盖 Fusion 配置、XXL 作业 JSON 与运行上下文、Groovy 多作业、Base64、普通 AES 双向转换、脏数据统计和日志过滤 |
| StreamingJobContainerTest | 7 项通过，覆盖检查点提交、失败恢复、取消和首次写出失败后重试。该次重试从原始 abcdef 开始，两次均写出 bcd，记录两次转换、一次成功提交 |
| TransformerExecutionPlanTest | 4 项通过，覆盖顺序、失败清理、参数位置、嵌套调用恢复 |
| Worker 独立 JUnit 运行 | AggregationNodeExecutorRegressionTest、SecurityTransformerSupportTest 和 StreamingTaskWorkerExecutorTest 共 29 项通过，覆盖十种打包插件、部署契约不匹配、缺失计划、旧任务状态与流式回调 |

外部验证采用执行器使用的原生 JobContainer 和作业配置。未启动生产 XXL-JOB、Redis 及外部数据库，也未对外部平台添加 Studio 授权逻辑。

### 普通作业基线

[LegacyTransformerBenchmark](src/test/java/com/jdragon/aggregation/core/job/LegacyTransformerBenchmark.java) 对比提交 `67b836015755ca60845c230975807d2897b90931` 与当时的改动。使用同一测试入口、同一依赖类路径，将原提交中改动前的 Core 和加载器类单独编译到临时目录，基线组运行时将该目录置于类路径最前。每轮启动独立 JVM，参数为 `-Xms96m -Xmx256m -XX:ActiveProcessorCount=2`，先预热 10 万行，再执行 5 次，每次 100 万行。Reader 每行生成五个字符串字段，第一列经过 dx_substr，Writer 检查每行结果和总数。两组均无 RecordGuard。

| 运行顺序 | 版本 | 五次耗时中位数（秒） | 吞吐量中位数（行/秒） |
|---|---|---:|---:|
| 1 | 当前 | 0.360 | 2776368 |
| 2 | 原提交 | 0.348 | 2872572 |
| 3 | 原提交 | 0.439 | 2280305 |
| 4 | 当前 | 0.176 | 5679179 |

按相邻轮次比较，当前版本第一轮吞吐量低约 3.3%，第二轮高约 149%。同机并行构建期间波动较大，未观察到一致方向的回退，也无法据此得出稳定提升比例。

### Worker 原生列与 SQLite 写入

[TransformerPlanBenchmark](../data-aggregation-studio/backend/studio-worker/src/test/java/com/jdragon/studio/worker/runtime/TransformerPlanBenchmark.java) 是独立运行的测试入口。使用 Worker 测试类路径并加入 sqlite-jdbc 3.46.1.3，在 DataAggregation 或其子目录执行 `com.jdragon.studio.worker.runtime.TransformerPlanBenchmark`。默认每组 100 万行，可用 `-Dbenchmark.rows=1000` 做小规模复测。

使用和基线测试相同的 JVM 参数。每组使用同结构的 SQLite 内存表，每 1000 行批量写入，提交后执行 COUNT 并核对首列的原值标记。授权决策、任务查询与资产元数据使用合成测试数据及 Mock。执行期间使用真实的 CollectionSecurityService、CollectionRecordGuard、配置解密、打包插件、原接收端转换 和 JDBC 写出。计时覆盖生成行、转换、最终校验、批量写入及提交，不含策略构造、插件计划初始化和提交后的查询。

| 场景 | 写入行数 | 秒 | 行/秒 | 进程 CPU 秒 | GC 次数 / 毫秒 | 堆采样峰值 MiB | 原接收端步骤 / 实际调用 | 参数解密 | 固定插件数 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 普通 | 1000000 | 1.547 | 646498 | 1.797 | 14 / 19 | 82 | 0 / 0 | 0 | 0 |
| 单列遮蔽 | 1000000 | 2.046 | 488731 | 3.328 | 17 / 25 | 83 | 1 / 1000000 | 0 | 1 |
| 五列遮蔽 | 1000000 | 2.731 | 366203 | 3.063 | 33 / 28 | 82 | 5 / 5000000 | 0 | 1 |
| 单列 AES | 1000000 | 7.232 | 138274 | 8.453 | 63 / 74 | 83 | 1 / 1000000 | 1 | 1 |
| AES、SHA256 和三列遮蔽 | 1000000 | 7.118 | 140485 | 7.297 | 104 / 94 | 83 | 5 / 5000000 | 2 | 3 |

每组只创建一次执行计划。配置解密次数通过 Mockito 在初始化前清零、写出后验证，处理行期间未增加。固定插件数按 PluginRuntimeSession 的不同坐标计数，ResolvedPlugin 的单实例缓存由单测验证。每组尝试数、处理数和数据库查询行数均与输入一致。堆采样不含 SQLite 原生内存。该测试未经过调度和网络，不能替代完整部署环境的吞吐量验收。
