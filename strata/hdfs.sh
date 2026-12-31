#!/bin/bash
set -eu
export HADOOP_YARN_HOME=/opt/hadoop HADOOP_MAPRED_HOME=/opt/hadoop
cat > "$HADOOP_CONF_DIR/core-site.xml" <<'XML'
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://namenode:9000</value></property>
</configuration>
XML
cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<'XML'
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file:///hdfs/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///hdfs/data</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>1000</value></property>
</configuration>
XML
if [ "$1" = namenode ] && [ ! -f /hdfs/name/current/VERSION ]; then
    hdfs namenode -format -nonInteractive strata
fi
exec hdfs "$1"
