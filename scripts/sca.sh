#!/usr/bin/env bash
#
# Software-composition analysis: builds the jar, writes SBOMs, and scans them for known vulnerabilities.
#
#   Syft  - reads the built jar (what is really shipped) and writes a CycloneDX SBOM
#   Grype - scans that SBOM, and the SBOM Maven generated from the dependency graph, against the
#           vulnerability database; fails on High or above unless listed in .grype.yaml
#
# Both tools run as pinned Docker images, so nothing is installed on the host. Needs Docker, Java 21 and Maven.
# The vulnerability database changes daily, so this can turn red without any code change. That is why it is a
# separate gate (scheduled in CI) and not part of `mvn verify`, which must stay deterministic.
#
#
# Usage: scripts/sca.sh
set -euo pipefail

SYFT_IMAGE="anchore/syft:v1.55.0"
GRYPE_IMAGE="anchore/grype:v0.121.0"

cd "$(dirname "$0")/.."
OUT="target/sca"
CACHE="${GRYPE_DB_CACHE:-$HOME/.cache/dlq-healing-agent/grype}"
JAR="target/dlq-healing-agent-0.1.0-SNAPSHOT.jar"

# Run the containers as the calling user (files they write are then not root-owned: matters on Linux and in CI).
# That user has no home directory and the image's /tmp is not writable by it, so both are provided; without them
# Grype cannot create its database download files and fails with exit 1 on a fresh runner (empty cache).
RUN_AS=(--user "$(id -u):$(id -g)" --tmpfs /tmp:rw,mode=1777 -e HOME=/tmp)

# An ignore in .grype.yaml may carry a line "# expires-when-published: group:artifact:version". Once that version is on
# Maven Central the ignore is stale: fail, so it is removed together with the version bump and not forgotten.
# SCA_MAVEN_REPO exists so the check can be tested against a version that does exist.
REPO="${SCA_MAVEN_REPO:-https://repo.maven.apache.org/maven2}"
expired=0
while read -r coords; do
  IFS=: read -r group artifact version <<<"$coords"
  url="$REPO/${group//.//}/$artifact/$version/$artifact-$version.pom"
  if curl -fsI --max-time 20 "$url" >/dev/null 2>&1; then
    echo "STALE IGNORE: $coords is now on Maven Central. Upgrade to it and delete the matching entry in .grype.yaml." >&2
    expired=1
  fi
done < <(sed -n 's/^[[:space:]]*# expires-when-published:[[:space:]]*\([^[:space:]]*\).*/\1/p' .grype.yaml)
[ "$expired" -eq 0 ] || exit 3

# Runs one stage. A failure that is not a finding is retried (Docker pulls, the Grype database download and the Maven
# downloads fail now and then on a fresh runner). The output of every attempt is shown, and the last failure is reported
# as a GitHub annotation that names the stage and carries the end of its output: CI logs cannot be read without a login,
# annotations can. Exit code 2 is Grype's "vulnerabilities found" and is never retried.
stage() { # name command...
  local name="$1" rc n=1 log tail_text; shift
  log="$(mktemp)"
  while :; do
    "$@" >"$log" 2>&1 && rc=0 || rc=$?
    cat "$log"
    [ "$rc" -eq 0 ] && { rm -f "$log"; return 0; }
    if [ "$rc" -eq 2 ] || [ "$n" -ge "${SCA_ATTEMPTS:-3}" ]; then
      # workflow commands need %, CR and LF escaped
      tail_text="$(tail -n 25 "$log" | tr -d '\r' | cut -c1-300 | sed 's/%/%25/g' | awk '{printf "%s%%0A", $0}')"
      echo "::error title=SCA stage failed::$name exited $rc after $n attempt(s)%0A$tail_text"
      rm -f "$log"
      return "$rc"
    fi
    echo "   $name exited $rc (attempt $n); retrying in ${SCA_RETRY_SECONDS:-15}s" >&2
    n=$((n + 1)); sleep "${SCA_RETRY_SECONDS:-15}"
  done
}

# Maven's own network retries: more attempts per download and no reuse of connections the runner's network has dropped.
MVN_NET=(-Dmaven.wagon.http.retryHandler.count=5 -Dmaven.wagon.httpconnectionManager.ttlSeconds=25
         -Daether.connector.http.connectionMaxTtl=25)

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }

# Always rebuild from clean: a stale SBOM left in target/ once reported an old library version.
stage "Maven build" mvn -B -q "${MVN_NET[@]}" clean package -DskipTests
mkdir -p "$OUT" "$CACHE"

echo "== SBOM from the built jar (Syft)"
stage "Syft SBOM" docker run --rm "${RUN_AS[@]}" -v "$PWD/target:/in:ro" -v "$PWD/$OUT:/out" "$SYFT_IMAGE" \
  "/in/$(basename "$JAR")" -o cyclonedx-json=/out/syft.cdx.json
cp target/classes/META-INF/sbom/application.cdx.json "$OUT/maven.cdx.json"
echo "   $OUT/syft.cdx.json  and  $OUT/maven.cdx.json"

status=0
for sbom in syft.cdx.json maven.cdx.json; do
  echo "== Vulnerability scan of $sbom (Grype, fails on High or above)"
  stage "Grype scan of $sbom" docker run --rm "${RUN_AS[@]}" -v "$PWD/$OUT:/in:ro" -v "$PWD/.grype.yaml:/config/.grype.yaml:ro" -v "$CACHE:/cache" \
    -e GRYPE_DB_CACHE_DIR=/cache "$GRYPE_IMAGE" "sbom:/in/$sbom" -c /config/.grype.yaml || status=$?
done

if [ "$status" -eq 0 ]; then echo "== SCA passed"; else echo "== SCA FAILED (exit $status)" >&2; fi
exit "$status"
