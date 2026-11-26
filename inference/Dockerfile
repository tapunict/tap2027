# Spark client for the inference servers: no model inside, just an HTTP client
FROM apache/spark:4.3.0-python3
USER root
RUN pip install --no-cache-dir "pandas<3" pyarrow openai
USER spark
