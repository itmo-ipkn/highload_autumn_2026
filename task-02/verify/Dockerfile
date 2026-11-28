FROM python:3.14-slim

WORKDIR /app

COPY verify/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY verify/main.py ./verify/main.py

CMD ["python", "verify/main.py"]
