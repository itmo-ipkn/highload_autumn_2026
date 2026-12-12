ARG HADOOP_VERSION=3.3.6
FROM apache/hadoop:${HADOOP_VERSION}

# В образе apache/hadoop (CentOS 7) python3 может отсутствовать, а Streaming без него
# не работает. Установка идёт ТОЛЬКО если python3 реально нет — иначе шаг пропускается.
# CentOS 7 с июня 2024 EOL: зеркала выключены, поэтому репозитории переводим на vault.
USER root
RUN if ! command -v python3 >/dev/null 2>&1; then \
      sed -i 's/^mirrorlist=/#mirrorlist=/; s|^#baseurl=http://mirror.centos.org|baseurl=http://vault.centos.org|' \
          /etc/yum.repos.d/CentOS-*.repo 2>/dev/null || true; \
      yum install -y python3 && yum clean all; \
    fi \
    && python3 --version \
    && hadoop version | head -n 1
