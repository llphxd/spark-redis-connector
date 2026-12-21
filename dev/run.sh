#!/usr/bin/env bash
# Run a standalone Java probe against Spark's dependencies and a packaged connector.
set -euo pipefail
version=$1
jarfile=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
probe=${3:-Compatibility}
case $version in
  3.*) binary=2.12 ;;
  4.*) binary=2.13 ;;
  *) exit 2 ;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# Retry only transient failures during Maven resolution. Run the probe just once.
for attempt in 1 2 3; do
  if mvn -B -q -U -f dev/runtime.xml -Dscala.binary="$binary" -Dspark.version="$version" \
      org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath \
      -Dmdep.outputFile="$work/cp" >"$work/maven.log" 2>&1; then
    break
  fi
  cat "$work/maven.log" >&2
  if [[ $attempt == 3 ]] || ! grep -Eiq 'status code: (429|50[0234])|too many requests|timed out|connection reset' "$work/maven.log"; then
    exit 1
  fi
  echo "Retrying Spark $version dependency resolution in $((attempt * 15)) seconds" >&2
  sleep "$((attempt * 15))"
done
cp=$(cat "$work/cp")
javac -cp "$cp" -d "$work/classes" "dev/$probe.java"
jar cf "$work/probe.jar" -C "$work/classes" .
export SPARK_LOCAL_IP=127.0.0.1
cd "$work"
java --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp "$cp" org.apache.spark.deploy.SparkSubmit \
  --master 'local[2]' --conf spark.ui.enabled=false --class "$probe" --jars "$jarfile" \
  probe.jar "$version" "$jarfile" "${REDIS_TEST_PORT:-6379}"
