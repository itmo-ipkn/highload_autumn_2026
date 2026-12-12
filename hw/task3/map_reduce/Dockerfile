FROM apache/hadoop:3.3.6
USER root
RUN sed -i -e 's|^mirrorlist=|#mirrorlist=|g' \
           -e 's|^#baseurl=http://mirror.centos.org|baseurl=https://vault.centos.org|g' \
           /etc/yum.repos.d/CentOS-*.repo && \
    yum install -y python3 && \
    yum clean all
USER hadoop
