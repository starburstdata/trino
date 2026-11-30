#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Starts a Hive (default 3.1.3) metastore + HiveServer2 in ONE container (a6-hive) on trino-repro-net.
# Warehouse is file:///data/a6_hive/warehouse, bind-mounted at the same path in Hive and in trino-repro.
# HS2 JVM runs in Asia/Kathmandu (like the old product-test env) so time zone conversions are visible.
# Usage: a6_hive_setup.sh start [image]  |  a6_hive_setup.sh stop
set -e
IMG=${2:-apache/hive:3.1.3}
CONF=/tmp/trino-repro/a6_hiveconf
T="docker exec "$TRINO_CONTAINER" trino --execute"
if [ "$1" = stop ]; then
  $T "DROP CATALOG IF EXISTS a6_hmsh" || true
  $T "DROP CATALOG IF EXISTS a6_hms" || true
  docker rm -f a6-hive
  rm -rf /tmp/trino-repro/data/a6_hive "$CONF"
  exit 0
fi
mkdir -p $CONF /tmp/trino-repro/data/a6_hive/warehouse && chmod -R a+rwx /tmp/trino-repro/data/a6_hive
cat > $CONF/hive-site.xml <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property><name>hive.server2.enable.doAs</name><value>false</value></property>
  <property><name>hive.tez.exec.inplace.progress</name><value>false</value></property>
  <property><name>hive.exec.scratchdir</name><value>/opt/hive/scratch_dir</value></property>
  <property><name>hive.user.install.directory</name><value>/opt/hive/install_dir</value></property>
  <property><name>tez.runtime.optimize.local.fetch</name><value>true</value></property>
  <property><name>hive.exec.submit.local.task.via.child</name><value>false</value></property>
  <property><name>mapreduce.framework.name</name><value>local</value></property>
  <property><name>tez.local.mode</name><value>true</value></property>
  <property><name>hive.execution.engine</name><value>tez</value></property>
  <property><name>metastore.warehouse.dir</name><value>file:///data/a6_hive/warehouse</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>file:///data/a6_hive/warehouse</value></property>
  <property><name>metastore.metastore.event.db.notification.api.auth</name><value>false</value></property>
  <property><name>hive.metastore.disallow.incompatible.col.type.changes</name><value>false</value></property>
  <property><name>hive.support.concurrency</name><value>true</value></property>
  <property><name>hive.txn.manager</name><value>org.apache.hadoop.hive.ql.lockmgr.DbTxnManager</value></property>
  <property><name>hive.exec.dynamic.partition.mode</name><value>nonstrict</value></property>
  <property><name>hive.stats.autogather</name><value>false</value></property>
  <property><name>tez.am.resource.memory.mb</name><value>512</value></property>
  <property><name>hive.tez.container.size</name><value>512</value></property>
</configuration>
XML
docker run -d --name a6-hive --platform linux/amd64 --network trino-repro-net --memory 3g \
  -e SERVICE_NAME=metastore -e HIVE_CUSTOM_CONF_DIR=/opt/a6conf -e SERVICE_OPTS="-Xmx448m" \
  -v $CONF:/opt/a6conf -v /tmp/trino-repro/data/a6_hive:/data/a6_hive $IMG
until docker logs a6-hive 2>&1 | grep -q "Starting Hive Metastore Server\|Starting HiveMetaStore\|Schema initialization failed"; do sleep 3; done
sleep 10
docker exec -d a6-hive bash -c 'export HIVE_CONF_DIR=/opt/hive/conf HADOOP_CONF_DIR=/opt/hive/conf TEZ_CONF_DIR=/opt/hive/conf; export HADOOP_CLASSPATH="$TEZ_HOME/*:$TEZ_HOME/lib/*"; export HADOOP_CLIENT_OPTS="-Xmx900m -Duser.timezone=Asia/Kathmandu"; cd /tmp; exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service hiveserver2 --hiveconf hive.metastore.uris=thrift://localhost:9083 > /tmp/hs2.log 2>&1'
until docker exec a6-hive bash -c '(echo > /dev/tcp/localhost/10000) 2>/dev/null'; do sleep 3; done
# Hadoop FS (file: scheme) is needed: the test-only local FS lists files as local:/// and silently skips HMS file:/ locations.
$T "CREATE CATALOG a6_hmsh USING hive WITH (\"hive.metastore.uri\"='thrift://a6-hive:9083', \"fs.hadoop.enabled\"='true', \"hive.non-managed-table-writes-enabled\"='true', \"hive.temporary-staging-directory-enabled\"='false')"
$T "CREATE CATALOG a6_hms USING hive WITH (\"hive.metastore.uri\"='thrift://a6-hive:9083', \"fs.local.enabled\"='true', \"local.location\"='/', \"hive.non-managed-table-writes-enabled\"='true', \"hive.temporary-staging-directory-enabled\"='false')"
