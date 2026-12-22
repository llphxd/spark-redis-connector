# Compatibility and performance

## Packaged JAR checks

The 0.2.3 release candidate passed the following local checks with Java 17 and standalone Redis 7.4.2 on macOS arm64. Each row used a single unchanged shaded JAR. The harness checks the Spark version and the code sources of the provider, reader, writer and Jedis. It runs as a separate SparkSubmit process with no connector build directories on the classpath.

| Compile baseline | Runtime versions tested | Result |
| --- | --- | --- |
| Spark 3.3.4, Scala 2.12 | 3.3.4, 3.4.4, 3.5.1, 3.5.8 | All six layouts passed on each runtime |
| Spark 4.0.0, Scala 2.13 | 4.0.0, 4.1.0, 4.1.4, 4.2.1, 4.3.0 | All six layouts passed on each runtime |

The [probe](../dev/Compatibility.java) checks strings, field and wide hashes, sets, lists, and sorted sets. It compares collected rows and counts, checks counts, keys and values in List array mode, tests overwrite with Decimal values, and queries scalar rows by equality and IN. A separate Scala integration test checks SCAN calls with Redis INFO commandstats and reads 2,048 entries per collection with a page size of 31. Both build baselines passed 40 tests each. Use a dedicated Redis server with no other clients when running it.

The same nine runtimes were also checked locally with OpenLineage 1.56.0. COMPLETE events traced JDBC (H2) → Redis DB 3 → Parquet → Redis DB 0, including the two field mappings on each edge. This additional agent check is separate from the CI probe.

The tests use local mode. They do not establish compatibility with all patch versions, vendor builds, remote executor classpaths, or Redis Cluster.

## Local benchmark

The following benchmark numbers are from 0.2.0. [Benchmark.java](../dev/Benchmark.java) ran on Spark 4.2.1 with local[2], the Spark 4.0.0 build and Redis on loopback. Each run used 20,000 unique string keys, 64-byte values and a 600-second TTL. Two warm-ups preceded five timed actions per case. The samples below are sorted and include Spark job overhead.

| Operation | Samples (ms) | Median (ms) |
| --- | --- | ---: |
| Write pipeline 1 | 252, 254, 258, 260, 284 | 258 |
| Write pipeline 100 | 36, 36, 37, 38, 44 | 37 |
| Read pipeline 1 | 376, 395, 423, 460, 467 | 423 |
| Read pipeline 100 | 107, 107, 120, 122, 126 | 120 |
| Numeric cast then equality | 106, 108, 110, 119, 126 | 110 |
| String key equality | 26, 29, 31, 32, 46 | 31 |

Reads compute the sum of value lengths to prevent column pruning. The last two cases count one matching row. Casting the key prevents pushdown and adds CPU work, so that comparison includes both the cast and scanning. Batch size 1 uses the same pipeline implementation. These are tuning comparisons, not a comparison with the previous release. Network latency, Redis load, skew and JVM warm-up can change the results.

## Reproduce

Use JDK 17, Maven and an isolated Redis on localhost. The scripts default to port 6379. Test and benchmark keys use random prefixes and expire automatically.

```bash
export REDIS_TEST_PORT=6379
mvn -Pspark3,spark4 package
dev/run.sh 3.5.8 spark3/target/*-spark3_2.12-*-all.jar
dev/run.sh 4.3.0 spark4/target/*-spark4_2.13-*-all.jar
dev/run.sh 4.2.1 spark4/target/*-spark4_2.13-*-all.jar Benchmark
```
