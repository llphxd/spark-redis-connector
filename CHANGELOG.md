# Changelog

## [0.2.3](docs/releases/v0.2.3.md)

- Set collection TTLs only for keys with successful writes in each batch.
- Reject conflicting read column names and duplicate write columns before deleting keys.
- Use pipelined TYPE for List array reads that skip values. This requires TYPE permission.
- Document hash field naming and overlapping overwrite risks. Cancel outdated PR runs and require the full matrix.

## [0.2.2](docs/releases/v0.2.2.md)

- Include the Spark major version in Maven artifact IDs and JAR filenames (`spark3_2.12` and `spark4_2.13`). Update scripts that refer to the old filenames when upgrading.
- Add Spark 4.3.0 to the compatibility matrix using the existing Spark 4.0.0 build baseline.
- Run the full matrix on PRs and release tags, limit parallel jobs to three and retry transient Maven runtime download failures. Keep both builds and Redis integration tests on main.
- Refresh GitHub Actions and restore guidance for testing unlisted Spark versions.

## [0.2.1](docs/releases/v0.2.1.md)

- Expose Redis dataset identifiers through Spark DataSource V2 for OpenLineage [#25](https://github.com/llphxd/spark-redis-connector/issues/25). No new runtime dependency is required.

## [0.2.0](docs/releases/v0.2.0.md)

- Build Scala 2.12 and 2.13 artifacts from the same sources. The proposed Central group is `io.github.llphxd`. Existing package names and the `redis` provider name stay unchanged.
- Push string key equality and IN into eligible reads. Pipeline GET, HMGET and TYPE, and avoid copying the entire key list into executor reader factories.
- Page collection reads. Hash field rows and sets now require HSCAN and SSCAN permissions. SCAN order is unspecified.
- Bound TTL bookkeeping to one pipeline. Repeated collection writes across batches refresh expiry.
- Reject NULL required values, invalid batch sizes and key-only wide hash writes. Add Decimal conversion and reject unsupported column types early.
- Verify packaged JARs against real Spark and Redis. Add PySpark and benchmark examples.
