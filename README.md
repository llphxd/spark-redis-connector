# spark-redis-connector

<p align="center">
  <strong>Language / 语言</strong><br/>
  English · <a href="README.zh-CN.md"><strong>📖 中文文档</strong></a>
</p>

`spark-redis-connector` is a Spark SQL connector for Redis built around Spark DataSource V2.

The project intentionally focuses on Spark SQL and DataFrame APIs only. It does not carry the legacy RDD, DStream, Spark Streaming, or DataSource V1 APIs from older Spark Redis connectors.

## Features

- Spark SQL `USING redis` and DataFrame `.format("redis")` support.
- Batch read/write support for Redis string, hash, set, list, and sorted set.
- Redis native data types are exposed as table layouts instead of legacy RDD APIs.
- Redis key discovery uses `SCAN` for pattern-based reads.
- A shaded `all` jar is published for local Spark testing.

Redis Streams are intentionally left for a separate design because batch stream reads and structured streaming have different offset and commit semantics.

## Compatibility

| Spark versions tested in CI | Scala | Maven | JAR |
| --- | --- | --- | --- |
| 3.3.4, 3.4.4, 3.5.1, 3.5.8 | 2.12 | `mvn package` | `spark-redis-connector-spark3_2.12-<version>-all.jar` |
| 4.0.0, 4.1.0, 4.1.4, 4.2.1, 4.3.0 | 2.13 | `mvn -Pspark4 package` | `spark-redis-connector-spark4_2.13-<version>-all.jar` |

Build with JDK 17. The connector uses Jedis 5.1.5. CI builds once against Spark 3.3.4 and once against 4.0.0, then runs each unchanged JAR on the listed runtimes. Scala 2.12 and 2.13 require different JARs.

Use a Java version supported by your Spark distribution. The table lists the exact versions covered by CI. Other Spark versions may also work. Choose a JAR matching your Scala binary version and verify reads and writes in your own Spark and Redis environment.

## Quick Start

Choose the matching `-all.jar` from [GitHub Releases](https://github.com/llphxd/spark-redis-connector/releases), or run `mvn -Pspark3,spark4 package` and check `spark3/target/` and `spark4/target/`. The examples use Spark 3. Substitute your version for `<version>`. For Spark 4, replace `spark3_2.12` with `spark4_2.13`.

Starting with `v0.2.2`, JAR filenames and Maven artifact IDs include the Spark major version. For `v0.2.0` and `v0.2.1`, use `spark-redis-connector_2.12-<version>-all.jar` for Spark 3 or `spark-redis-connector_2.13-<version>-all.jar` for Spark 4.

[PySpark example](examples/redis.py) · [Benchmarks and compatibility](docs/performance.md) · [Changelog](CHANGELOG.md) · [Release guide](docs/release.md)

```bash
spark-submit --master 'local[2]' --jars spark3/target/spark-redis-connector-spark3_2.12-0.2.3-all.jar examples/redis.py
```

PySpark on Spark 4.3.0

```bash
spark-submit --master 'local[2]' --jars spark4/target/spark-redis-connector-spark4_2.13-0.2.3-all.jar examples/redis.py
```

### Spark SQL CLI

```bash
spark-sql \
  --jars spark-redis-connector-spark3_2.12-<version>-all.jar
```

Then run:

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

## Examples

Read Redis hashes with Spark SQL:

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

Read the same data with the DataFrame API:

```scala
val users = spark.read
  .format("redis")
  .option("type", "hash")
  .option("keys.pattern", "user:*")
  .option("key.prefix", "user:")
  .schema("key STRING, name STRING, age INT")
  .load()
```

Write Redis hashes:

```scala
users.write
  .format("redis")
  .option("type", "hash")
  .option("key.column", "key")
  .mode("append")
  .save()
```

The connector reports Redis command errors to Spark. If a write task aborts, it discards the batch it has yet to start sending. Redis may already have applied commands from a failed batch, and Spark may retry the task.

Overwrite is supported as truncate-style overwrite when `keys` or `keys.pattern` identifies the target keyspace.

> **Avoid overwriting the Redis keys you are reading.** Spark may read the input after deletion, so even a successful job can lose data. For overlapping key ranges, first write the input to independent storage, then read that copy for the overwrite.

The connector checks that the input schema contains the required columns before deleting keys. Deletion uses the supplied key list or pattern directly, across Redis types and prefixes. If the write fails after deletion, the target can be empty or contain only part of the new data.

## Type Documentation

The connector supports batch reads and writes for the five core Redis data types. See the detailed type guides for schemas, SQL examples, DataFrame examples, and type-specific options.

| Redis type | Default read schema | Write command | Guide |
| --- | --- | --- | --- |
| `string` | `key STRING`, `value STRING` | `SET` / `SETEX` | [String](docs/types/string.md) |
| `hash` | `key STRING`, `field STRING`, `value STRING` | `HSET` | [Hash](docs/types/hash.md) |
| `list` | `key STRING`, `index LONG`, `value STRING` | `RPUSH` / `LPUSH` | [List](docs/types/list.md) |
| `set` | `key STRING`, `value STRING` | `SADD` | [Set](docs/types/set.md) |
| `zset` | `key STRING`, `member STRING`, `score DOUBLE` | `ZADD` | [Sorted Set](docs/types/zset.md) |

## Schema Usage

Spark can infer a default schema for each Redis data type when you do not declare one in SQL or DataFrame code. Use a custom schema when you want Spark types other than `STRING`, when you want a wide table for Redis hashes, or when your write path needs explicit column names such as `key`, `field`, `value`, `member`, or `score`.

## Core Options

| Option | Applies to | Required | Description | Default |
| --- | --- | --- | --- | --- |
| `type` | Read, Write | No | Redis data type: `string`, `hash`, `set`, `list`, `zset` | `hash` |
| `host` | Read, Write | No | Redis host. Example: `host='localhost'` or `host='redis.example.com'` | `localhost` |
| `port` | Read, Write | No | Redis port. Example: `port='6379'` | `6379` |
| `user` | Read, Write | No | Redis ACL user. Example: `user='default'` | unset |
| `password` | Read, Write | No | Redis password. Example: `password='secret'` | unset |
| `database` | Read, Write | No | Redis logical database. Example: `database='1'` | `0` |
| `timeout` | Read, Write | No | Redis connection and socket timeout in milliseconds. Example: `timeout='3000'` | `2000` |
| `connection.pool.max.total` | Read, Overwrite deletion | No | Maximum Redis connections in each pool. Example `connection.pool.max.total='16'`. | `8` |
| `connection.pool.max.idle` | Read, Overwrite deletion | No | Maximum idle Redis connections in each pool. Example `connection.pool.max.idle='8'`. | `8` |
| `connection.pool.min.idle` | Read, Overwrite deletion | No | Minimum idle Redis connections in each pool. Example `connection.pool.min.idle='1'`. | `0` |
| `ssl.enabled` | Read, Write | No | Enable SSL/TLS. Example: `ssl.enabled='true'` | `false` |
| `ssl.truststore.path` | Read, Write | No | Truststore path used for SSL/TLS. Example: `ssl.truststore.path='/path/to/redis.jks'` | unset |
| `ssl.truststore.password` | Read, Write | No | Truststore password used for SSL/TLS. Example: `ssl.truststore.password='changeit'` | unset |
| `ssl.truststore.type` | Read, Write | No | Truststore type. Example: `ssl.truststore.type='PKCS12'` | `JKS` |
| `keys.pattern` | Read, Overwrite | Conditional | Redis key pattern used for `SCAN` during reads and truncate-style overwrite. Example: `keys.pattern='user:*'` | unset |
| `keys` | Read, Overwrite | Conditional | Comma-separated explicit keys used for reads and truncate-style overwrite. Example: `keys='user:1,user:2'` | unset |
| `key.column` | Read, Write | No | Spark column that contains or receives the Redis key. Example: `key.column='id'` writes row `id=1001` as Redis key `1001` unless `key.prefix` is set | `key` |
| `key.prefix` | Read, Write | No | Prefix stripped from returned Spark keys during reads and prepended to Redis keys during writes. Example: reading Redis key `user:1001` returns Spark key `1001`; writing Spark key `1001` writes Redis key `user:1001` | empty |
| `value.column` | Read, Write | No | Value column for string, set, list, and hash field/value mode. Example: `value.column='payload'` | `value` |
| `field.column` | Read, Write | No | Hash field column in field/value mode. Example: `field.column='field_name'` | `field` |
| `member.column` | Read, Write | No | Sorted set member column. Example: `member.column='item'` | `member` |
| `score.column` | Read, Write | No | Sorted set score column. Example: `score.column='rank_score'` | `score` |
| `list.read.mode` | Read | No | List read mode: `explode` returns `key,index,value`; `array` returns `key,values`. Example: `list.read.mode='array'` | `explode` |
| `list.write.command` | Write | No | List write command: `lpush` or `rpush`. Example: `list.write.command='lpush'` | `rpush` |
| `scan.count` | Read, Overwrite | No | Redis `SCAN COUNT` hint used during key discovery. Example: `scan.count='5000'` | `1000` |
| `keys.per.partition` | Read, Overwrite | No | Maximum discovered keys assigned to each Spark input partition or delete batch. Example: `keys.per.partition='2000'` | `1000` |
| `read.collection.page.size` | Read | No | List and ZSet range size, HSCAN and SSCAN count hint | `1000` |
| `read.pipeline.size` | Read | No | Keys per pipeline for strings and wide hashes. Reduce for large values. | `100` |
| `write.pipeline.size` | Write | No | Queued Redis command count that triggers a flush after processing a row. Example `write.pipeline.size='1000'`. | `1000` |
| `ttl` | Write | No | Expiration in seconds. With `0`, string writes clear the existing TTL and collection writes keep it. | `0` |

For a positive `ttl`, string writes use `SETEX`. Hash, set, list, and sorted set writes use a second pipeline to run `EXPIRE` once per successfully written key in each batch. Later batches refresh the TTL. A failure between steps can leave keys without a TTL, and concurrent replacement of a key can affect which value expires.

Reads and overwrite writes require `keys` or `keys.pattern`. When both are supplied, the connector uses the explicit `keys` list.

Batch sizes and `scan.count` must be positive and `ttl` must be nonnegative. Scalar types include strings, integers, floating-point numbers, booleans and decimals. Required write columns cannot contain NULL. Wide hashes require at least one non-key column. NULL fields are skipped. An all-NULL payload writes nothing and sets no TTL. Overwrite still deletes matching keys first and cannot roll back on row errors.

Use distinct names for active columns. A hash schema containing `field.column` (default `field`) selects the field/value layout. If a wide hash has a business column with that name, set `field.column` to an unused name on both reads and writes.

## OpenLineage

Configure the [OpenLineage Spark agent](https://openlineage.io/docs/integrations/spark/extending/) separately to collect lineage. The connector exposes two DataSource V2 table properties without bundling the agent or sending events itself.

| Property | Example |
| --- | --- |
| `openlineage.dataset.namespace` | `redis://cache:6379/3` |
| `openlineage.dataset.name` | `orders:*` |

On database 3 of the same instance, an append with `key.prefix=orders:` and a read with `keys.pattern=orders:*` identify the same dataset. The default database is 0.

- Use `keys.pattern` unless explicit `keys` take precedence. Otherwise fall back to a nonempty `key.prefix` followed by `*`. Without either source of a name, both properties are omitted.
- The identifier describes the table configuration, independent of query filters. Match the pattern to the write scope. Explicit key lists and credentials are excluded from these properties. Hosts, patterns and prefixes are visible in metadata, so avoid sensitive values there.

## Build

You do not need to build from source if you use the release jar from GitHub Releases.

```bash
mvn test
```

Run integration tests against a dedicated local Redis instance with JDK 17. Test keys use a random prefix and expire after 120 seconds.

```bash
REDIS_TEST_PORT=6379 SPARK_LOCAL_IP=127.0.0.1 JAVA_TOOL_OPTIONS="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED" mvn test
```

Build the connector jars:

```bash
mvn package
```

This creates two jars under `spark3/target/` (the version comes from `pom.xml`):

- `spark-redis-connector-spark3_2.12-<version>.jar`: connector classes only.
- `spark-redis-connector-spark3_2.12-<version>-all.jar`: connector plus runtime dependencies such as Jedis.

For local Spark SQL testing, use the `all` jar:

```bash
spark-shell \
  --jars spark3/target/spark-redis-connector-spark3_2.12-<version>-all.jar
```

## Design Notes

String key equality and `IN` can bypass SCAN for explicit keys, exact patterns, `*` and literal prefixes such as `user:*`. Complex glob patterns, numeric keys and computed expressions retain Spark filtering. Key scope and prefix stripping still apply.

Hash field rows and sets now use `HSCAN` and `SSCAN`. Update ACLs accordingly. Deduplication retains field names or members per key. Lists and sorted sets use ranges. List array mode materializes the full list only when reading `values`. Pagination offers no snapshot, so concurrent updates may duplicate or omit elements.

The connector supports standalone Redis. When a pattern requires scanning, the driver collects and deduplicates the matching keys from Redis `SCAN` before planning input partitions or deleting keys for overwrite. `keys.per.partition` bounds the number of keys in each input partition or deletion batch. Driver memory for key discovery still grows with the total number of distinct keys matched.

The scan path supports Spark column pruning. Wide-hash reads use `HMGET` for the selected hash fields.

For strings, wide hashes and lists in array mode, projecting only the key or no columns uses Redis `TYPE` to skip missing keys and keys of other types. Wide-hash reads also use `TYPE` when every selected field is absent. Include `TYPE` when granting command-specific ACL permissions for these reads.

The driver uses a Jedis pool for pattern scans and overwrite deletion. Read tasks use executor-side pools. Each write task opens a dedicated Redis connection, so the number of concurrent write tasks determines how many writer connections can be open.

Each write task buffers commands locally and sends them in a Redis pipeline when the command count reaches `write.pipeline.size` after processing a row. The task flushes any remaining commands on commit.

The next important engineering steps are:

- Add Redis Cluster slot-aware partitioning.
- Add Testcontainers integration tests for ACL, TLS, and cluster.
- Decide whether Redis Streams should be batch-only first or include structured streaming in a separate module.
