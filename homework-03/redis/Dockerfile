FROM python:3.12.3-alpine3.19

WORKDIR /opt/hw3
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY rate_limiter.py .

ENTRYPOINT ["python", "rate_limiter.py"]
