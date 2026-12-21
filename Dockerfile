FROM eclipse-temurin:17-jre-jammy AS java
FROM apache/airflow:2.10.5-python3.11
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk SPARK_LOCAL_IP=127.0.0.1 OPENBLAS_NUM_THREADS=1
RUN pip install --no-cache-dir --timeout 180 pyspark==3.5.5 delta-spark==3.3.1 scikit-learn==1.5.2
RUN mkdir -p /opt/airflow/jars && cd /opt/airflow/jars && for jar in io/delta/delta-spark_2.12/3.3.1/delta-spark_2.12-3.3.1.jar io/delta/delta-storage/3.3.1/delta-storage-3.3.1.jar org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar; do curl -fsSLO --retry 4 https://repo.maven.apache.org/maven2/$jar || exit 1; done
ENV PATH="/opt/java/openjdk/bin:${PATH}"
RUN pip install --no-cache-dir joblib==1.4.2 cloudpickle==2.2.1 && pip check
RUN java -version && python -c "import airflow, delta, sklearn, pandas, psycopg2"
