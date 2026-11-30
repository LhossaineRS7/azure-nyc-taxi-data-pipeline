FROM apache/airflow:3.3.2

USER airflow
RUN pip install --no-cache-dir \
    pandas \
    pyarrow \
    sqlalchemy \
    "psycopg[binary]" \
    azure-storage-blob \
    python-dotenv \
    requests \
    click \
    tqdm \
