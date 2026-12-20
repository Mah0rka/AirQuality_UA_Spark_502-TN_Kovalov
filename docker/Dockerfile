# Spark з Python і бібліотеками для ETL, ML і MLflow
FROM spark:python3

USER root
RUN pip3 install --no-cache-dir \
        numpy==1.26.4 pandas==2.2.3 pyarrow==18.1.0 requests==2.32.3 \
        scikit-learn==1.5.2 matplotlib==3.9.2 psycopg2-binary==2.9.10 \
        mlflow==3.1.4 \
 && python3 -c "import urllib.request as u; u.urlretrieve('https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar', '/opt/spark/jars/postgresql-42.7.4.jar')"
USER spark
