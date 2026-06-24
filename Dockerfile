FROM apache/airflow:3.2.0

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev gcc \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir \
    "pandas>=2.2.0" \
    "psycopg2-binary>=2.9.0" \
    "requests>=2.32.0" \
    "openpyxl>=3.1.0" \
    "pytz>=2024.1"
