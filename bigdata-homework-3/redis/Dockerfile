FROM python:3.11-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir redis==5.2.1
COPY benchmark.py booking.lua release.lua ./
ENTRYPOINT ["python", "benchmark.py"]
