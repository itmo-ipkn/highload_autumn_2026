ARG PYTHON_BASE=python:3.12-slim
FROM ${PYTHON_BASE}
ARG PIP_INDEX_URL=https://mirror.yandex.ru/pypi/web/simple/
WORKDIR /app
RUN pip install --no-cache-dir --timeout 15 --retries 2 \
        --index-url "${PIP_INDEX_URL}" redis==5.2.1 \
    || pip install --no-cache-dir --timeout 15 --retries 2 \
        --index-url https://repository.rt.ru/repository/pypi-pypi.org/simple/ redis==5.2.1 \
    || pip install --no-cache-dir --timeout 15 --retries 2 \
        --index-url https://mirrors.aliyun.com/pypi/simple/ redis==5.2.1
COPY load.py /app/load.py
CMD ["python", "-u", "/app/load.py"]
