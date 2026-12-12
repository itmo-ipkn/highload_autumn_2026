FROM python:3.12-slim
RUN pip install --no-cache-dir "redis[hiredis]==5.2.1"
COPY ratelimit_load.py /app/ratelimit_load.py
WORKDIR /app
ENTRYPOINT ["python", "-u", "/app/ratelimit_load.py"]
CMD ["run"]
