FROM eclipse-temurin:17-jre AS java
FROM apache/airflow:2.10.5-python3.11
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH="/opt/java/openjdk/bin:${PATH}"
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.5" pyspark==3.5.3 delta-spark==3.2.1 great-expectations==0.18.22 mlflow==2.17.2 streamlit==1.41.1 pymysql==1.1.1 requests==2.32.3 pandas==2.1.4
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
WORKDIR /app
