FROM python:3.12-slim

WORKDIR /app
RUN pip install --no-cache-dir "redis==5.2.1"

COPY load_test.py /app/load_test.py
ENTRYPOINT ["python3", "load_test.py"]
