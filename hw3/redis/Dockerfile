FROM python:3.12-alpine
RUN pip install --no-cache-dir redis==5.2.1
WORKDIR /app
COPY load.py .
CMD ["python", "load.py"]
