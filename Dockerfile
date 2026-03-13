FROM quay.io/centos/centos:stream9-minimal
RUN microdnf -y update && microdnf -y install java-17-openjdk curl-minimal tar ca-certificates gzip && microdnf clean all
ENV HADOOP_VERSION=3.3.6
RUN curl -fSL https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz | tar -xz -C /opt && ln -s /opt/hadoop-${HADOOP_VERSION} /opt/hadoop
# Detect JAVA_HOME dynamically during build (robusto para centos9 y openjdk17):
RUN export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java)))) && \
    echo "JAVA_HOME=$JAVA_HOME" >> /etc/environment && \
    echo "export JAVA_HOME=$JAVA_HOME" >> /etc/profile.d/java_home.sh
ENV JAVA_HOME=/etc/alternatives/java_sdk_17
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin:/opt/hadoop/sbin
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
EXPOSE 9870 8088 9864
ENTRYPOINT ["/entrypoint.sh"]
