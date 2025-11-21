FROM apache/airflow:2.5.1

USER root
RUN apt-get update && \
    apt-get install -y openjdk-11-jdk curl && \
    apt-get clean

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

RUN mkdir -p /opt/airflow/jars \
             /opt/spark/jars \
             /usr/local/spark/jars

# ✅ Copiar desde dags/jars/
COPY dags/jars/mysql-connector-j-9.5.0.jar /opt/airflow/jars/
COPY dags/jars/mysql-connector-j-9.5.0.jar /opt/spark/jars/
COPY dags/jars/mysql-connector-j-9.5.0.jar /usr/local/spark/jars/

RUN chown -R airflow:root /opt/airflow/jars /opt/spark/jars /usr/local/spark/jars 2>/dev/null || true

ENV SPARK_CLASSPATH=/opt/airflow/jars/mysql-connector-j-9.5.0.jar:/opt/spark/jars/mysql-connector-j-9.5.0.jar
ENV PYSPARK_SUBMIT_ARGS="--jars /opt/airflow/jars/mysql-connector-j-9.5.0.jar pyspark-shell"

USER airflow

RUN pip install --no-cache-dir \
    pyspark==3.4.4 \
    mysql-connector-python==8.0.33 \
    sodapy \
    pandas \
    pymysqls

USER airflow