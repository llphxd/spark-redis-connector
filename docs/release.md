# Release guide

## GitHub

Keep the parent version and both module parent references in sync. Add release notes in `docs/releases/v<version>.md`, review the changelog and run the compatibility checks in [performance.md](performance.md). A pushed tag such as `v0.2.0` triggers the release job. CI builds the thin and shaded JARs for both Scala versions once, checks their digests and runs the shaded artifacts across the runtime matrix. The release job checks that the tag matches both filenames and publishes all four JARs and SHA256SUMS. Branch pushes and pull requests do not publish.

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
