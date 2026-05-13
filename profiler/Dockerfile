FROM python:3.10-slim

WORKDIR /app

RUN pip install --no-cache-dir trino psycopg2-binary

COPY profiler.py /app/profiler.py

CMD ["python", "profiler.py"]
