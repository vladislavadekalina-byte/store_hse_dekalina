FROM apache/airflow:2.11.0-python3.11
RUN pip install --no-cache-dir 'apache-airflow==2.11.0' \
    'apache-airflow-providers-trino==6.2.0' 'trino==0.334.0' && pip check
