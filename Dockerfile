FROM apache/airflow:3.1.7
RUN pip install uv
RUN uv pip install dbt-core dbt-snowflake --system
ENV PATH="/home/airflow/.local/bin:$PATH"