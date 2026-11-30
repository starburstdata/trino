#!/bin/sh
# Runs a 2-node Trino cluster (coordinator that also schedules work + 1 worker) inside one container.
set -e
for n in c w; do
  mkdir -p /tmp/$n/catalog /tmp/$n/data
  printf -- '-server\n-Xmx900m\n-XX:+ExitOnOutOfMemoryError\n-XX:ReservedCodeCacheSize=128M\n-Djdk.attach.allowAttachSelf=true\n' > /tmp/$n/jvm.config
  printf 'node.environment=a5\nnode.id=a5-%s\nnode.data-dir=/tmp/%s/data\n' $n $n > /tmp/$n/node.properties
  printf 'connector.name=hive\nhive.metastore=file\nhive.metastore.catalog.dir=local:///tmp/a5h\nfs.local.enabled=true\nlocal.location=/\n' > /tmp/$n/catalog/hive.properties
done
printf 'coordinator=true\nnode-scheduler.include-coordinator=true\nhttp-server.http.port=8080\ndiscovery.uri=http://localhost:8080\n' > /tmp/c/config.properties
printf 'coordinator=false\nhttp-server.http.port=8081\ndiscovery.uri=http://localhost:8080\n' > /tmp/w/config.properties
mkdir -p /tmp/a5h
/usr/lib/trino/bin/launcher run --etc-dir /tmp/w --data-dir /tmp/w/data > /tmp/w.log 2>&1 &
exec /usr/lib/trino/bin/launcher run --etc-dir /tmp/c --data-dir /tmp/c/data
