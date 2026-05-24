# =============================================================================
#  Spark Batch Job image — bitnami/spark:3.5
#  Conception phase, Section 9: "Hadoop-AWS and PostgreSQL JDBC JARs added."
#
#  We bake the JARs into the image at build time (reproducible, no runtime
#  Maven resolution). Versions are pinned to match the Hadoop 3.3.x that
#  Spark 3.5 ships with.
#
#  NOTE: Bitnami moved its free Docker Hub images to the `bitnamilegacy`
#  namespace on 2025-08-28 (docker.io/bitnami/spark:3.5 now returns
#  "not found"). We pin to the frozen legacy image, which is byte-identical
#  to the last free release and keeps the same internal layout
#  (/opt/bitnami/spark/jars, user 1001, spark-submit on PATH).
# =============================================================================
FROM bitnamilegacy/spark:3.5

USER root

ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG POSTGRES_JDBC_VERSION=42.7.3
ARG MAVEN=https://repo1.maven.org/maven2

# Hadoop-AWS (s3a://) + matching AWS SDK bundle + PostgreSQL JDBC driver.
RUN set -eux; \
    JARS=/opt/bitnami/spark/jars; \
    curl -fSL "${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
        -o "${JARS}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fSL "${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" \
        -o "${JARS}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"; \
    curl -fSL "${MAVEN}/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
        -o "${JARS}/postgresql-${POSTGRES_JDBC_VERSION}.jar"

# psycopg2 used only for the post-write atomic promote() call.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY jobs/ /opt/jobs/

WORKDIR /opt/jobs

# The image runs as the non-root UID 1001, which has no home directory. Without
# this, Java resolves user.home to "?" and Spark's Ivy resolver fails at launch
# with: "basedir must be absolute: ?/.ivy2/local". Give it a writable HOME and
# point the Ivy cache at an absolute path under /tmp.
ENV HOME=/tmp

# UID 1001 also has no /etc/passwd entry once we bypass Bitnami's entrypoint, so
# Hadoop's UserGroupInformation fails its OS login lookup with
# "LoginException: NullPointerException: invalid null input: name". Giving Hadoop
# an explicit user name makes it skip the OS lookup entirely.
ENV HADOOP_USER_NAME=spark
USER 1001

# Default command runs the aggregation in local mode. Airflow overrides args.
ENTRYPOINT ["spark-submit", "--master", "local[*]", \
            "--conf", "spark.jars.ivy=/tmp/.ivy2", \
            "/opt/jobs/batch_aggregate.py"]
