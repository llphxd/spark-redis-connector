# spark-redis-connector

<p align="center">
  <strong>Language / 语言</strong><br/>
  <a href="README.md"><strong>📖 English README</strong></a> · 中文
</p>

`spark-redis-connector` 是一个基于 Spark DataSource V2 的 Redis Spark SQL 连接器。

项目只聚焦 Spark SQL 和 DataFrame API，不包含旧版 Spark Redis connector 中的 RDD、DStream、Spark Streaming 或 DataSource V1 API。

## 功能特性

- 支持 Spark SQL `USING redis` 和 DataFrame `.format("redis")`。
- 支持 Redis string、hash、set、list、sorted set 的批读写。
- 以 Redis 原生数据类型映射 Spark 表结构，不引入旧 RDD API。
- 读路径使用 `SCAN` 做模式匹配的 key 发现。
- 发布包含 Jedis 等运行时依赖的 shaded `all` jar，便于本地 Spark 测试。

Redis Streams 会单独设计，因为批读取 Streams 和 Structured Streaming 的 offset、commit 语义不同。

## 兼容性

| CI 验证的 Spark 版本 | Scala | Maven | JAR |
| --- | --- | --- | --- |
| 3.3.4, 3.4.4, 3.5.1, 3.5.8 | 2.12 | `mvn package` | `spark-redis-connector-spark3_2.12-<version>-all.jar` |
| 4.0.0, 4.1.0, 4.1.4, 4.2.1, 4.3.0 | 2.13 | `mvn -Pspark4 package` | `spark-redis-connector-spark4_2.13-<version>-all.jar` |

使用 JDK 17 和 Jedis 5.1.5。CI 只用 Spark 3.3.4、4.0.0 各编译一次，再将对应的同一个 JAR 交给表中各版本运行。Scala 2.12 和 2.13 的 JAR 不能混用。

请使用所选 Spark 发行版支持的 Java 版本。上表列出 CI 覆盖的具体版本。未列出的 Spark 版本也可能正常运行，建议使用与 Scala 二进制版本匹配的 JAR，在自己的 Spark 和 Redis 环境中验证读写兼容性。

## 快速开始

从 [GitHub Releases](https://github.com/llphxd/spark-redis-connector/releases) 选择匹配 Scala 版本的 `-all.jar`，或运行 `mvn -Pspark3,spark4 package`，输出位于 `spark3/target/` 和 `spark4/target/`。示例使用 Spark 3，请将 `<version>` 换成版本号，Spark 4 用户请将 `spark3_2.12` 替换为 `spark4_2.13`。

从 `v0.2.2` 起，JAR 文件名和 Maven artifactId 均包含 Spark 大版本。下载 `v0.2.0` 或 `v0.2.1` 时，Spark 3 请选择 `spark-redis-connector_2.12-<version>-all.jar`，Spark 4 请选择 `spark-redis-connector_2.13-<version>-all.jar`。

[PySpark 示例](examples/redis.py) · [性能与兼容性测试](docs/performance.md) · [更新日志](CHANGELOG.md) · [发布流程](docs/release.md)

```bash
spark-submit --master 'local[2]' --jars spark3/target/spark-redis-connector-spark3_2.12-0.2.3-all.jar examples/redis.py
```

Spark 4.3.0 的 PySpark 示例

```bash
spark-submit --master 'local[2]' --jars spark4/target/spark-redis-connector-spark4_2.13-0.2.3-all.jar examples/redis.py
```

### Spark SQL CLI

```bash
spark-sql \
  --jars spark-redis-connector-spark3_2.12-<version>-all.jar
```

然后执行：

```sql
CREATE OR REPLACE TEMPORARY VIEW redis_users (
  key STRING,
  name STRING,
  age INT
)
USING redis
OPTIONS (
  type='hash',
  host='localhost',
  port='6379',
  keys.pattern='user:*',
  key.prefix='user:'
);

SELECT * FROM redis_users;
```

如果 Redis 中的 key 是 `user:1001`，配置 `key.prefix='user:'` 后，Spark 查询结果中的 `key` 会是 `1001`。

### Spark Shell

```bash
spark-shell \
  --jars spark-redis-connector-spark3_2.12-<version>-all.jar
```

```scala
val users = spark.read
  .format("redis")
  .option("type", "hash")
  .option("host", "localhost")
  .option("port", "6379")
  .option("keys.pattern", "user:*")
  .option("key.prefix", "user:")
  .schema("key STRING, name STRING, age INT")
  .load()

users.show()
```

## 示例

使用 Spark SQL 读取 Redis hash：

```sql
CREATE OR REPLACE TEMPORARY VIEW redis_users (
  key STRING,
  name STRING,
  age INT
)
USING redis
OPTIONS (
  type='hash',
  keys.pattern='user:*',
  key.prefix='user:'
);

SELECT key, name, age FROM redis_users;
```

使用 DataFrame API 读取相同数据：

```scala
val users = spark.read
  .format("redis")
  .option("type", "hash")
  .option("keys.pattern", "user:*")
  .option("key.prefix", "user:")
  .schema("key STRING, name STRING, age INT")
  .load()
```

写入 Redis hash：

```scala
users.write
  .format("redis")
  .option("type", "hash")
  .option("key.column", "key")
  .option("key.prefix", "user:")
  .mode("append")
  .save()
```

连接器会将 Redis 命令错误传给 Spark。写入任务中止时会丢弃尚未开始发送的批次。Redis 可能已经执行了失败批次中的部分命令，Spark 也可能重试该任务。

当 `keys` 或 `keys.pattern` 标识目标 keyspace 时，支持 truncate 风格的 overwrite。

> **切勿直接覆盖输入数据所在的 Redis 键范围。** Spark 可能在删除后才读取输入，即使作业成功也可能丢失数据。范围重叠时，先将输入完整写入独立存储，再从该副本读取并覆盖。

连接器会在删除 key 前检查输入 schema 是否包含必需列。删除直接使用配置的 key 列表或 pattern，可以匹配不同 Redis 类型和前缀的 key。如果在删除后写入失败，目标可能为空或只包含部分新数据。

## 类型文档

连接器支持 Redis 五种核心数据类型的批读写。每种类型的 schema、SQL 示例、DataFrame 示例和类型相关参数见详细文档。

| Redis 类型 | 默认读 schema | 写命令 | 文档 |
| --- | --- | --- | --- |
| `string` | `key STRING`, `value STRING` | `SET` / `SETEX` | [String](docs/types/string.md) |
| `hash` | `key STRING`, `field STRING`, `value STRING` | `HSET` | [Hash](docs/types/hash.md) |
| `list` | `key STRING`, `index LONG`, `value STRING` | `RPUSH` / `LPUSH` | [List](docs/types/list.md) |
| `set` | `key STRING`, `value STRING` | `SADD` | [Set](docs/types/set.md) |
| `zset` | `key STRING`, `member STRING`, `score DOUBLE` | `ZADD` | [Sorted Set](docs/types/zset.md) |

## Schema 使用说明

当 SQL 或 DataFrame 代码没有声明 schema 时，Spark 会使用每种 Redis 数据类型的默认 schema。需要 Spark 类型不只是 `STRING`、希望把 Redis hash 读成宽表、或者写入路径需要明确 `key`、`field`、`value`、`member`、`score` 等列名时，应使用自定义 schema。

## 核心参数

| 参数 | 适用于 | 是否必填 | 说明 | 默认值 |
| --- | --- | --- | --- | --- |
| `type` | 读、写 | 否 | Redis 数据类型：`string`、`hash`、`set`、`list`、`zset` | `hash` |
| `host` | 读、写 | 否 | Redis host | `localhost` |
| `port` | 读、写 | 否 | Redis port | `6379` |
| `user` | 读、写 | 否 | Redis ACL user | 未设置 |
| `password` | 读、写 | 否 | Redis password | 未设置 |
| `database` | 读、写 | 否 | Redis logical database | `0` |
| `timeout` | 读、写 | 否 | Redis connection 和 socket timeout，单位毫秒 | `2000` |
| `connection.pool.max.total` | 读、Overwrite 删除 | 否 | 每个连接池的最大连接数 | `8` |
| `connection.pool.max.idle` | 读、Overwrite 删除 | 否 | 每个连接池的最大空闲连接数 | `8` |
| `connection.pool.min.idle` | 读、Overwrite 删除 | 否 | 每个连接池的最小空闲连接数 | `0` |
| `ssl.enabled` | 读、写 | 否 | 是否启用 SSL/TLS | `false` |
| `ssl.truststore.path` | 读、写 | 否 | SSL/TLS truststore 路径 | 未设置 |
| `ssl.truststore.password` | 读、写 | 否 | SSL/TLS truststore password | 未设置 |
| `ssl.truststore.type` | 读、写 | 否 | SSL/TLS truststore type | `JKS` |
| `keys.pattern` | 读、Overwrite | 条件必填 | 读和 overwrite 删除时用于 `SCAN` 的 Redis key pattern | 未设置 |
| `keys` | 读、Overwrite | 条件必填 | 显式 Redis key 列表，逗号分隔 | 未设置 |
| `key.column` | 读、写 | 否 | Spark 中表示 Redis key 的列名 | `key` |
| `key.prefix` | 读、写 | 否 | 读时从 Spark 返回的 key 中移除该前缀，写时给 Redis key 加上该前缀 | 空 |
| `value.column` | 读、写 | 否 | string、set、list 和 hash field/value 模式使用的 value 列 | `value` |
| `field.column` | 读、写 | 否 | hash field/value 模式使用的 field 列 | `field` |
| `member.column` | 读、写 | 否 | zset member 列 | `member` |
| `score.column` | 读、写 | 否 | zset score 列 | `score` |
| `list.read.mode` | 读 | 否 | list 读取模式：`explode` 返回 `key,index,value`；`array` 返回 `key,values` | `explode` |
| `list.write.command` | 写 | 否 | list 写入命令：`lpush` 或 `rpush` | `rpush` |
| `scan.count` | 读、Overwrite | 否 | Redis `SCAN COUNT` hint | `1000` |
| `keys.per.partition` | 读、Overwrite | 否 | 每个 Spark 输入分区或删除批次的最大 key 数 | `1000` |
| `read.collection.page.size` | 读 | 否 | List、ZSet 范围大小，Hash 明细和 Set 的 SCAN COUNT 提示 | `1000` |
| `read.pipeline.size` | 读 | 否 | String 和宽表 Hash 每批请求的 key 数。值较大时可调小以降低内存占用。 | `100` |
| `write.pipeline.size` | 写 | 否 | 每处理一行后检查待发送命令数，达到该阈值时发送批次 | `1000` |
| `ttl` | 写 | 否 | 过期时间，单位秒。为 `0` 时，string 写入清除已有 TTL，集合类型写入保留已有 TTL | `0` |

`ttl` 为正数时，string 使用 `SETEX` 写入。hash、set、list 和 zset 在每批写入后，用第二个 Pipeline 对写入成功的 key 各执行一次 `EXPIRE`。后续批次会刷新 TTL。两步之间发生故障可能导致 TTL 未设置，并发替换同名 key 也会影响结果。

读取和 Overwrite 写入需要配置 `keys` 或 `keys.pattern`。两者同时配置时，连接器使用显式的 `keys` 列表。

批次大小和 `scan.count` 必须为正数，`ttl` 不能为负。标量支持 STRING、整数、浮点数、BOOLEAN 和 DECIMAL。写入必需列不能为 NULL。宽表 Hash 至少需要一个非 key 列，忽略 NULL 字段，全部字段为 NULL 的行不写入也不设置 TTL。Overwrite 仍会先删除匹配的 key，行级错误不会回滚删除操作。

读写使用的列名必须互不冲突。Hash 的完整表结构包含 `field.column`（默认 `field`）时使用明细模式。宽表有同名业务列时，请将读写两端的 `field.column` 改为未使用的名称。

## OpenLineage

使用 [OpenLineage Spark Agent](https://openlineage.io/docs/integrations/spark/extending/) 时，连接器通过 Spark DataSource V2 的 `Table.properties()` 提供下列数据集标识。Agent 由 Spark 作业单独配置，连接器不依赖 Agent，也不自行发送事件。

| 属性 | 示例 |
| --- | --- |
| `openlineage.dataset.namespace` | `redis://cache:6379/3` |
| `openlineage.dataset.name` | `orders:*` |

在同一实例的数据库 3 中，用 `key.prefix=orders:` 追加写入和用 `keys.pattern=orders:*` 读取会得到同一标识。默认数据库为 0。

- 未配置 `keys` 时优先使用 `keys.pattern`。否则或缺少模式时，使用非空 `key.prefix` 加 `*`。两者都不可用时省略这两个属性。
- 标识描述表配置，查询过滤条件不会改变它。请确保模式与写入范围一致。连接器不会将显式键列表或密码放入这两个属性，但主机、模式和前缀会出现在元数据中，请避免在其中使用敏感信息。

## 构建

如果使用 GitHub Releases 中的 release jar，不需要从源码构建。

```bash
mvn test
```

使用独立的本地 Redis 运行集成测试（JDK 17），测试 key 使用随机前缀并在 120 秒后过期。

```bash
REDIS_TEST_PORT=6379 SPARK_LOCAL_IP=127.0.0.1 JAVA_TOOL_OPTIONS="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED" mvn test
```

构建 connector jar：

```bash
mvn package
```

默认在 `spark3/target/` 下生成两个 jar（版本号来自 `pom.xml`）：

- `spark-redis-connector-spark3_2.12-<version>.jar`：仅包含 connector classes。
- `spark-redis-connector-spark3_2.12-<version>-all.jar`：包含 connector 和 Jedis 等运行时依赖。

本地 Spark SQL 测试推荐使用 `all` jar：

```bash
spark-shell \
  --jars spark3/target/spark-redis-connector-spark3_2.12-<version>-all.jar
```

## 设计说明

字符串 key 的 `=` 和 `IN` 过滤可直接定位物理 key，适用于显式 `keys`、精确模式、`*` 或 `user:*` 这样的字面前缀模式。复杂 glob、数字 key 和表达式保留 Spark 过滤。查询仍遵守前缀和键范围。

Hash 明细和 Set 分别使用 `HSCAN`、`SSCAN`，请更新 Redis ACL。两者在单个 key 内去重，仍需要保存字段名或成员。List 和 ZSet 分页读取，List array 模式只在读取 `values` 时构造完整数组。分页不提供快照，并发修改可能导致遗漏或重复。

连接器支持 standalone Redis。需要扫描 `keys.pattern` 时，Driver 通过 Redis `SCAN` 收集匹配的 key 并去重，再规划读取分区或执行 Overwrite 删除。`keys.per.partition` 限制每个读取分区或删除批次的 key 数量。Driver 发现 key 所需的内存仍会随匹配的不同 key 总数增长。

读取支持 Spark 列裁剪。宽表 hash 读取使用 `HMGET` 获取选中的 hash 字段。

读取 string、宽表 hash 和 array 模式的 list 时，如果只选 key 或没有选中任何列，连接器会使用 Redis `TYPE` 跳过缺失或类型不匹配的 key。宽表 hash 在选中的字段都不存在时也会使用 `TYPE`。如果按命令配置 Redis ACL，请为这些查询授予 `TYPE` 权限。

Driver 使用 Jedis 连接池执行模式扫描和 Overwrite 删除，读取任务使用 Executor 端的连接池。每个写入任务单独建立 Redis 连接，写入连接数取决于同时运行的写入任务数。

每个写入任务先在本地缓冲命令，处理完一行后如果命令数达到 `write.pipeline.size`，就通过 Redis pipeline 发送批次。任务提交时会发送剩余命令。

后续重要工程方向：

- 增加 Redis Cluster slot-aware partitioning。
- 增加 ACL、TLS、cluster 的 Testcontainers 集成测试。
- 决定 Redis Streams 先支持 batch-only，还是放在单独模块中支持 structured streaming。

