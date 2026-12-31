FROM eclipse-temurin:21-jre-jammy AS jre
FROM python:3.12-slim-trixie AS runtime
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PYTHONPATH=/app PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
    SPARK_LOCAL_IP=127.0.0.1 HADOOP_USER_NAME=hadoop
WORKDIR /app
COPY requirements.txt strata/jars.py ./
FROM runtime AS services
RUN python -m pip install --no-cache-dir -r requirements.txt && python jars.py
