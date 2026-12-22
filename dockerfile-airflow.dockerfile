# Dockerfile-airflow
FROM apache/airflow:2.9.3

# Switch to airflow user first
USER airflow
RUN pip install --no-cache-dir boto3 snowflake-connector-python

# Install dbt packages
RUN pip install --no-cache-dir dbt-core dbt-snowflake