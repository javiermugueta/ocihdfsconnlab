FROM quay.io/centos/centos:stream9-minimal
RUN microdnf -y update && microdnf -y install java-17-openjdk curl-minimal tar ca-certificates gzip openssh-clients hostname && microdnf clean all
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
# Override /opt/hadoop/etc/hadoop/slaves and yarn-site.xml to use only localhost, and force dfs.hosts and dfs.namenode.rpc-address to localhost for single node
RUN echo "localhost" > /opt/hadoop/etc/hadoop/slaves && \
    echo '<configuration><property><name>dfs.hosts</name><value>localhost</value></property><property><name>dfs.namenode.rpc-address</name><value>localhost:9000</value></property></configuration>' > /opt/hadoop/etc/hadoop/hdfs-site.xml && \
    echo '<configuration><property><name>yarn.resourcemanager.hostname</name><value>localhost</value></property></configuration>' > /opt/hadoop/etc/hadoop/yarn-site.xml && \
    sed -i 's@HADOOP_SECURE_DN_USER@#HADOOP_SECURE_DN_USER@g' /opt/hadoop/etc/hadoop/hadoop-env.sh

# Workaround: patch start-dfs.sh and start-yarn.sh to run as non-ssh pseudo-distributed on localhost
RUN sed -i 's/^\s*HADOOP_SSH_OPTS=.*/#HADOOP_SSH_OPTS=/' /opt/hadoop/sbin/start-dfs.sh && \
    sed -i 's/^\s*HADOOP_SSH_OPTS=.*/#HADOOP_SSH_OPTS=/' /opt/hadoop/sbin/start-yarn.sh && \
    sed -i 's/ ssh / /g' /opt/hadoop/sbin/start-dfs.sh /opt/hadoop/sbin/start-yarn.sh && \
    sed -i 's/ssh "$HDFS_NAMENODE_USER@$namenode"/bash -c/g' /opt/hadoop/sbin/start-dfs.sh && \
    sed -i 's/ssh "$HDFS_SECONDARYNAMENODE_USER@$secondary_namenode"/bash -c/g' /opt/hadoop/sbin/start-dfs.sh && \
    sed -i 's/ssh $HDFS_DATANODE_USER@$datanode"/bash -c/g' /opt/hadoop/sbin/start-dfs.sh && \
    sed -i 's/ssh $YARN_NODEMANAGER_USER@$nid"/bash -c/g' /opt/hadoop/sbin/start-yarn.sh && \
    sed -i 's/ssh $YARN_RESOURCEMANAGER_USER@$rmid"/bash -c/g' /opt/hadoop/sbin/start-yarn.sh && \
    sed -i 's/ssh $USER@$HOST"/bash -c/g' /opt/hadoop/sbin/start-yarn.sh

# Make JAVA_HOME available to sub-shells (ssh/logins) by putting it in profile.d
RUN echo "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-17.0.18.0.8-2.el9.aarch64" > /etc/profile.d/java_home.sh
RUN chmod +x /etc/profile.d/java_home.sh

ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin:/opt/hadoop/sbin
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
EXPOSE 9870 8088 9864
ENTRYPOINT ["/entrypoint.sh"]
