FROM python:3.14-slim

WORKDIR /app

COPY consumer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer/main.py ./consumer/main.py

CMD ["python", "consumer/main.py"]
