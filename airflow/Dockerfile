# =============================================================================
#  Airflow image — apache/airflow:2.9.0
#  Conception phase, Section 9: "DAG files mounted at runtime; Python
#  requirements for DAGs installed via requirements.txt."
#  Adds the Docker provider (DockerOperator launches the job containers) and
#  the Postgres provider.
# =============================================================================
FROM apache/airflow:2.9.0

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
