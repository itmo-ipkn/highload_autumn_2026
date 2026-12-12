FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir redis==5.2.1
COPY ratelimit.py loadtest.py ./
ENTRYPOINT ["python", "loadtest.py"]
