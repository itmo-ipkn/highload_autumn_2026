ARG HADOOP_BASE=apache/hadoop:3.4.1
FROM ${HADOOP_BASE}
USER root
ARG CENTOS_MIRROR=https://mirror.yandex.ru/centos/7.9.2009
RUN set -eux; \
    if ! command -v python3 >/dev/null; then \
      printf '[lab-base]\nname=CentOS 7 archive\nbaseurl=%s/os/$basearch/\nenabled=1\ngpgcheck=1\ngpgkey=file:///etc/pki/rpm-gpg/RPM-GPG-KEY-CentOS-7\n[lab-updates]\nname=CentOS 7 updates\nbaseurl=%s/updates/$basearch/\nenabled=1\ngpgcheck=1\ngpgkey=file:///etc/pki/rpm-gpg/RPM-GPG-KEY-CentOS-7\n' "$CENTOS_MIRROR" "$CENTOS_MIRROR" > /etc/yum.repos.d/lab-ru.repo; \
      yum --disablerepo='*' --enablerepo=lab-base,lab-updates --setopt=timeout=30 --setopt=retries=3 install -y python3; \
      yum clean all; \
      rm -rf /var/cache/yum; \
    fi; \
    python3 --version
COPY core-site.xml hdfs-site.xml mapred-site.xml /opt/hadoop/etc/hadoop/
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENTRYPOINT []
