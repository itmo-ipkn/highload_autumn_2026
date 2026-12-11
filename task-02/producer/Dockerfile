FROM python:3.14-slim

WORKDIR /app

COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer/main.py ./producer/main.py

CMD ["python", "producer/main.py"]
