FROM python:3.13.18-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY lock_load.py .

USER 65534
ENTRYPOINT ["python", "lock_load.py"]
