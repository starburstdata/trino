#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# trinodb/trino#15367 (Pinot smoke tests failed due to empty result) - analysis, not a data repro.
# 1) Test classes named in the issue no longer exist; 2) smoke test populates realtime tables from Kafka and never waits for
# ingestion; 3) no Pinot job failures in the last 100 master ci.yml runs.
R=${TRINO_SRC:?set TRINO_SRC to a Trino source checkout}; cd "$R"
echo "== classes from the issue on master:"; ls plugin/trino-pinot/src/test/java/io/trino/plugin/pinot/ | grep -E "Integration|SmokeTest|ConnectorTest"
echo "== removal/rename commits:"; git log --format='%h %ad %s' --date=short -1 bab146ab2fe; git log --format='%h %ad %s' --date=short -1 616aa8162f2; git log --format='%h %ad %s' --date=short -1 f2f7594cbaa
echo "== realtime tables created right after Kafka sends, no wait for ingestion:"
grep -n "sendMessages\|addRealTimeTable" plugin/trino-pinot/src/test/java/io/trino/plugin/pinot/TestPinotConnectorSmokeTest.java | head -6
grep -n "public void addRealTimeTable" -A 16 plugin/trino-pinot/src/test/java/io/trino/plugin/pinot/TestingPinotCluster.java | grep -i "wait\|count\|ingest" || echo "   (no ingestion wait in TestingPinotCluster.addRealTimeTable)"
echo "== failing Pinot jobs in last 100 master ci.yml runs:"
for r in $(gh run list -R trinodb/trino --workflow ci.yml --branch master --limit 100 --json databaseId,conclusion -q '.[]|select(.conclusion=="failure")|.databaseId'); do
  gh run view $r -R trinodb/trino --json jobs -q '.jobs[]|select(.conclusion=="failure")|.name' | grep -i pinot | sed "s/^/$r /"
done; echo "(end)"
