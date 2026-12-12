import os


MAX_REQUESTS = int(os.getenv("RATE_LIMIT_MAX"))
WINDOW_SECONDS = int(os.getenv("RATE_LIMIT_WINDOW_SECONDS"))
