#!/bin/sh
set -e
sed -i 's|^export JAVA_HOME.*|export JAVA_HOME=/usr/lib/jvm/jre-17-openjdk|g' /opt/hadoop/etc/hadoop/hadoop-env.sh
if [ ! -d "/opt/hadoop/dfs/name/current" ]; then
/opt/hadoop/bin/hdfs namenode -format -force -nonInteractive || true
fi
start-dfs.sh
start-yarn.sh
tail -f /dev/null
