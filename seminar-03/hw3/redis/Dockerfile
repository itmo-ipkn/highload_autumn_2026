FROM python:3.12-slim

# load.py talks RESP over a plain socket, so there is nothing to install:
# the same script runs in this container or on any host with Python 3.
COPY load.py /opt/load.py

WORKDIR /opt

CMD ["python", "/opt/load.py", "--url", "redis://redis:6379/0", "--mode", "load"]
