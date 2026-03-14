FROM quay.io/centos/centos:stream9-minimal
RUN microdnf -y update && microdnf -y install java-17-openjdk java-17-openjdk-devel curl-minimal tar ca-certificates gzip openssh-clients hostname && microdnf clean all
ENV HADOOP_VERSION=3.3.6
RUN curl -fSL https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz | tar -xz -C /opt && ln -s /opt/hadoop-${HADOOP_VERSION} /opt/hadoop

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-17.0.18.0.8-2.el9.aarch64
RUN ln -s $JAVA_HOME /usr/lib/jvm/java-17-openjdk
ENV HADOOP_HOME=/opt/hadoop

ENV HDFS_NAMENODE_USER=root
ENV HDFS_DATANODE_USER=root
ENV HDFS_SECONDARYNAMENODE_USER=root
ENV YARN_RESOURCEMANAGER_USER=root
ENV YARN_NODEMANAGER_USER=root

# Avoid SSH (localhost) usage: force Hadoop to use local mode, not ssh -- for single-node containers
RUN echo "export HADOOP_SSH_OPTS=\"-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null\"" >> /etc/profile.d/hadoop_ssh.sh && chmod +x /etc/profile.d/hadoop_ssh.sh
RUN echo "export HADOOP_SSH_OPTS=\"-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null\"" >> /opt/hadoop/etc/hadoop/hadoop-env.sh
RUN sed -i 's@HADOOP_MASTER=localhost@#HADOOP_MASTER=localhost@g' /opt/hadoop/etc/hadoop/hadoop-env.sh
# Override slaves/yarn/hdfs config for local standalone; patch start scripts for local sh (no ssh/hostname hoop)
RUN set -e && \
    echo "localhost" > /opt/hadoop/etc/hadoop/slaves && \
    sed -i 's@HADOOP_SECURE_DN_USER@#HADOOP_SECURE_DN_USER@g' /opt/hadoop/etc/hadoop/hadoop-env.sh && \
    echo '<configuration>\
<property><name>dfs.replication</name><value>1</value></property>\
<property><name>dfs.permissions.enabled</name><value>false</value></property>\
<property><name>dfs.namenode.rpc-address</name><value>localhost:9000</value></property>\
</configuration>' > /opt/hadoop/etc/hadoop/hdfs-site.xml && \
    echo '<configuration>\
<property><name>yarn.resourcemanager.hostname</name><value>localhost</value></property>\
<property><name>yarn.nodemanager.aux-services</name><value>mapreduce_shuffle</value></property>\
<property><name>yarn.resourcemanager.webapp.address</name><value>0.0.0.0:8088</value></property>\
<property><name>yarn.nodemanager.webapp.address</name><value>0.0.0.0:8042</value></property>\
</configuration>' > /opt/hadoop/etc/hadoop/yarn-site.xml && \
    echo '<configuration><property><name>mapreduce.framework.name</name><value>yarn</value></property></configuration>' > /opt/hadoop/etc/hadoop/mapred-site.xml && \
    rm -f /opt/hadoop/etc/hadoop/hosts && \
    sed -i "s/\$(hostname)/localhost/g" /opt/hadoop/sbin/start-dfs.sh /opt/hadoop/sbin/start-yarn.sh && \
    sed -i 's/ssh\b.*//g' /opt/hadoop/sbin/start-dfs.sh /opt/hadoop/sbin/start-yarn.sh && \
    sed -i 's/^\s*HADOOP_SSH_OPTS=.*/#HADOOP_SSH_OPTS=/' /opt/hadoop/sbin/start-dfs.sh /opt/hadoop/sbin/start-yarn.sh && \
    sed -i '/\bssh\b/d' /opt/hadoop/sbin/start-dfs.sh /opt/hadoop/sbin/start-yarn.sh && \
    sed -i 's/\r$//' /opt/hadoop/sbin/start-dfs.sh /opt/hadoop/sbin/start-yarn.sh

# Make JAVA_HOME available to sub-shells (ssh/logins) by putting it in profile.d
RUN echo "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-17.0.18.0.8-2.el9.aarch64" > /etc/profile.d/java_home.sh
RUN chmod +x /etc/profile.d/java_home.sh

ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin:/opt/hadoop/sbin:/usr/lib/jvm/java-17-openjdk-17.0.18.0.8-2.el9.aarch64/bin
# Symlink hadoop binary into /usr/bin for global access (required for non-login, podman exec shells)
RUN ln -s /opt/hadoop/bin/hadoop /usr/bin/hadoop

# Set HADOOP_CLASSPATH for MapReduce/HDFS client jars to be available for compilation
ENV HADOOP_CLASSPATH="/opt/hadoop/etc/hadoop:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/common/lib/*:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/hdfs/lib/*:/opt/hadoop/share/hadoop/mapreduce/*:/opt/hadoop/share/hadoop/mapreduce/lib/*:/opt/hadoop/share/hadoop/yarn/*:/opt/hadoop/share/hadoop/yarn/lib/*"

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

# --- FIX SINGLE NODE OPERATION: Replace entrypoint, do NOT use start-dfs.sh/start-yarn.sh ---
RUN mv /entrypoint.sh /entrypoint-ssh.sh

RUN cat <<'EOF' > /entrypoint.sh
#!/bin/sh
set -e

# Parche JVM para Guice+cglib+Java 17+
export HADOOP_OPTS="${HADOOP_OPTS} --add-opens=java.base/java.lang=ALL-UNNAMED"

sed -i "s|^export JAVA_HOME.*|export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-17.0.18.0.8-2.el9.aarch64|g" /opt/hadoop/etc/hadoop/hadoop-env.sh

# Aseguramos que la opción esté en hadoop-env.sh
grep -q -- '--add-opens=java.base/java.lang=ALL-UNNAMED' /opt/hadoop/etc/hadoop/hadoop-env.sh || \
echo 'export HADOOP_OPTS="$HADOOP_OPTS --add-opens=java.base/java.lang=ALL-UNNAMED"' >> /opt/hadoop/etc/hadoop/hadoop-env.sh

# Formatea solo si es necesario
if [ ! -d /opt/hadoop/data/dfs/name/current ]; then
  /opt/hadoop/bin/hdfs namenode -format -force -nonInteractive
fi

# Crea el dir de logs si falta
mkdir -p /opt/hadoop/logs

# Lanzar procesos en primer plano, guardar PIDs
/opt/hadoop/bin/hdfs namenode > /opt/hadoop/logs/namenode.log 2>&1 &
nn_pid=$!
/opt/hadoop/bin/hdfs datanode > /opt/hadoop/logs/datanode.log 2>&1 &
dn_pid=$!
/opt/hadoop/bin/yarn resourcemanager > /opt/hadoop/logs/resourcemanager.log 2>&1 &
rm_pid=$!
/opt/hadoop/bin/yarn nodemanager > /opt/hadoop/logs/nodemanager.log 2>&1 &
nm_pid=$!

sleep 4
tail -F /opt/hadoop/logs/*.log &

# Esperar a que termine cualquier proceso principal
wait $nn_pid $dn_pid $rm_pid $nm_pid
EOF

RUN chmod +x /entrypoint.sh

# Monta un directorio /shared en el contenedor para el intercambio de archivos con el host
VOLUME ["/shared"]

EXPOSE 9870 8088 9864
ENTRYPOINT ["/entrypoint.sh"]
