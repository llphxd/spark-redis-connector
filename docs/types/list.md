# Redis List

Use `type='list'` to read and write Redis lists.

## Read Layouts

Explode mode is the default:

| Column | Spark type | Description |
| --- | --- | --- |
| `key` | `STRING` | Redis key |
| `index` | `LONG` | Zero-based list index |
| `value` | `STRING` | List element |

Array mode returns one Spark row per Redis list key:

| Column | Spark type | Description |
| --- | --- | --- |
| `key` | `STRING` | Redis key |
| `values` | `ARRAY<STRING>` | All list elements |

## SQL Read: Explode

```sql
CREATE OR REPLACE TEMPORARY VIEW redis_list_items
USING redis
OPTIONS (
  type='list',
  keys.pattern='queue:*'
);

SELECT key, index, value FROM redis_list_items;
```

## SQL Read: Array

```sql
CREATE OR REPLACE TEMPORARY VIEW redis_lists
USING redis
OPTIONS (
  type='list',
  keys.pattern='queue:*',
  list.read.mode='array'
);

SELECT key, values FROM redis_lists;
```

## SQL Write

```sql
CREATE OR REPLACE TEMPORARY VIEW redis_list_out (
  key STRING,
  value STRING
)
USING redis
OPTIONS (
  type='list',
  list.write.command='rpush'
);

INSERT INTO redis_list_out
SELECT key, value FROM source_events;
```

## DataFrame Read

```scala
val items = spark.read
  .format("redis")
  .option("type", "list")
  .option("keys.pattern", "queue:*")
  .load()
```

## DataFrame Write

```scala
items.select("key", "value")
  .write
  .format("redis")
  .option("type", "list")
  .option("list.write.command", "rpush")
  .mode("append")
  .save()
```

If Spark retries a write task after Redis has already applied some of its `LPUSH` or `RPUSH` commands, the retry can add duplicate list elements.

In array mode, key-only projections and `count(*)` use pipelined `TYPE` checks without fetching list elements. The Redis user needs permission to run `TYPE`.

## Type-Specific Options

This section lists options most relevant to this Redis type. See the README Core Options section for the full option list.

| Option | Description |
| --- | --- |
| `key.prefix` | Prefix stripped from returned Spark keys during reads and prepended to Redis keys during writes. |
| `list.read.mode` | `explode` or `array`. Default: `explode`. |
| `list.write.command` | `rpush` or `lpush`. Default: `rpush`. |
| `value.column` | Column used as the list element on write. Default: `value`. |
| `ttl` | Positive values set a TTL in seconds. With `0` (default), writes keep any existing TTL. |

