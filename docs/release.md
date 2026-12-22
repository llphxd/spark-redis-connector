# Release guide

## GitHub

Use `Refs #123` in pull requests and commits to reference an issue without closing it. Leave the issue open after merge and release for reporter feedback. Closure is a separate, manual maintainer decision, even if the reporter does not respond.

Keep the parent version and both module parent references in sync. Add release notes in `docs/releases/v<version>.md`, review the changelog and run the compatibility checks in [performance.md](performance.md). A pushed tag such as `v0.2.3` triggers the release job.

The required `verify-pr` check passes only when both the build and the full compatibility matrix succeed. New commits cancel obsolete runs for the same PR.

Every PR and push to main or master runs both builds and Redis integration tests. PRs and release tags also run the full Spark matrix with at most three jobs in parallel. The build saves the Maven cache and the matrix jobs restore it read-only. Each probe retries transient runtime dependency downloads twice, waiting 15 and 30 seconds. Compilation and test failures stop the job immediately.

CI builds the thin and shaded JARs for both Scala versions once, checks their digests and runs the shaded artifacts across the runtime matrix. The release job checks that the tag matches all four filenames and publishes all four JARs and SHA256SUMS. Branch pushes and pull requests do not publish.

Before tagging, check both READMEs against the CI runtime matrix, including Spark 4.3.0. Keep the note about testing unlisted versions in the user's own environment. List the following four files in the release notes, substituting the release version for `<version>`.

- `spark-redis-connector-spark3_2.12-<version>.jar`
- `spark-redis-connector-spark3_2.12-<version>-all.jar`
- `spark-redis-connector-spark4_2.13-<version>.jar`
- `spark-redis-connector-spark4_2.13-<version>-all.jar`

Keep existing release assets and URLs unchanged.

## Maven Central

The proposed namespace is `io.github.llphxd`. Verify ownership in the [Central Portal](https://central.sonatype.org/register/namespace/) before deploying. The Java and Scala package names remain `io.github.sparkredis.connector`.

Run the local packaging check with JDK 17. This produces thin, shaded, sources and Scaladoc JARs for both modules without uploading them.

```bash
mvn -Pspark3,spark4,central -Dgpg.skip=true verify
```

For a release, configure a [Central user token](https://central.sonatype.org/publish/generate-portal-token/) under server ID `central` in the local Maven settings. Configure a GPG signing key with a published public key. Keep credentials out of the repository. Use the reviewed release commit and run:

```bash
mvn -Pspark3,spark4,central clean deploy
```

The [publishing plugin](https://central.sonatype.org/publish/publish-portal-maven/) uses manual publication. Check the parent POM, Scala-specific coordinates, signatures and validation results in the portal before publishing. Published versions cannot be replaced. The GitHub tag workflow does not deploy to Central.
