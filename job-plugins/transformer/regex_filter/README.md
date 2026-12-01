# 正则表达式过滤

`regex_filter` 在采集任务“过滤”分类中，根据指定字段的 Java 正则匹配结果保留或过滤整条记录。

| 参数顺序 | 参数名 | 说明 |
| --- | --- | --- |
| 1 | `saveOrDelete` | 必填，`save` 仅保留匹配记录；`delete` 删除匹配记录。 |
| 2 | `regex` | 必填，Java 正则表达式，使用 `Pattern.matcher(value).matches()` 整段匹配。 |

```json
{
  "name": "regex_filter",
  "parameter": {
    "columnIndex": 1,
    "paras": ["save", "^[A-Z]{2}[0-9]+$"]
  }
}
```

`columnIndex` 为从 0 开始的目标字段下标，由 Studio 根据字段映射顺序生成；参数顺序固定为 `[saveOrDelete, regex]`。默认区分大小写，可用 Java 内联标志如 `(?i)` 调整。正则及字段值都不做 trim，不自动补 `.*`，也不按逗号拆分表达式；在 JSON 中书写 `\d` 需要转义为 `\\d`，在 Studio 输入框直接填写 `\d`。

`null`、空字符串、纯空白视为不匹配，即 `save` 模式过滤，`delete` 模式保留。支持 STRING、INT、LONG、DOUBLE 列，数值采用 `Column.asString()` 表示匹配；其他列类型原样保留。过滤器不修改任何字段值或列类型。

`abc` 只匹配整个值为 `abc` 的字段；匹配字段中含有 `abc` 的值可填写 `.*abc.*`。Java 默认的 `.` 不匹配换行，多行值可按需要使用 `(?s).*abc.*`。

操作及正则缺失、非法操作、非字符串参数、参数数量或列下标错误、正则语法错误均使用框架 `TRANSFORMER_ILLEGAL_PARAMETER`。字段读取失败使用 `TRANSFORMER_RUN_EXCEPTION`。Studio 在任务保存及预览时校验操作和 Java 正则语法；直接使用框架时异常沿用既有转换失败处理。正常过滤返回 `null`，计入过滤行数并停止该行后续转换，不计为脏数据失败。

正则由受信任的任务配置用户提供；复杂回溯表达式处理长输入时可能增加 Worker 耗时，建议使用简单明确的表达式。实现使用 JDK 正则库，无新增运行依赖；每次调用的 Pattern 和 Matcher 均为局部对象，支持不同字段、不同参数及并发任务共用插件实例。

使用 JDK 17 构建、安装和验证：

```shell
mvn -f job-plugins/transformer/regex_filter/pom.xml verify install
```

交付物为 `target/aggregation/plugin/transformer/regex_filter` 目录和 `target/regex_filter.zip`。ZIP 包根目录包含实现 JAR、`transformer.json`、可执行配置模板和本说明，依赖复用 Worker 已有 core/commons。先通过现有插件仓库分发流程部署插件到全部执行节点，再发布 Studio 和执行规则元数据 SQL；本插件仅用于采集任务字段映射，不开放为在线数据服务或协议转换的响应过滤器。
