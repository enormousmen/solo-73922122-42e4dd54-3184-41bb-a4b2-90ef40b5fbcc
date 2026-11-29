FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    WAYBILL_DB_PATH=/app/data/waybills.db

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY wsgi.py ./

# The report registry lives in process memory, so the app must run as a
# single worker.  Threads keep checkpoint attempts, paging and the simulated
# release delay responsive while one request is sleeping.
RUN mkdir -p /app/data && chown -R nobody:nogroup /app/data

USER nobody

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=2)"

CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "1", "--worker-class", "gthread", "--threads", "8", "--timeout", "60", "--graceful-timeout", "10", "--access-logfile", "-", "--error-logfile", "-", "wsgi:app"]
