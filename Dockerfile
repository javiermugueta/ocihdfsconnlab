FROM quay.io/centos/centos:stream9-minimal
RUN microdnf -y update && microdnf -y install java-17-openjdk curl-minimal tar ca-certificates gzip && microdnf clean all
ENV HADOOP_VERSION=3.3.6
RUN curl -fSL https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz | tar -xz -C /opt && ln -s /opt/hadoop-${HADOOP_VERSION} /opt/hadoop

# Debug: print actually installed Java directories and java binary location
RUN ls -l /usr/lib/jvm && ls -l /usr/lib/jvm/java-17-openjdk* || true && which java && java -version

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin:/opt/hadoop/sbin
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
EXPOSE 9870 8088 9864
ENTRYPOINT ["/entrypoint.sh"]
