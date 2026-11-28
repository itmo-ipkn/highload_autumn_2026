FROM python:3.14-slim

WORKDIR /app

COPY grafana-dashboard/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY grafana-dashboard/main.py main.py
COPY grafana-dashboard/dashboards/*.json ./dashboards/

CMD ["python", "main.py"]
