FROM apache/spark:4.3.0

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip \
    && python3 -m pip install --no-cache-dir "numpy<2.4" \
    && rm -rf /var/lib/apt/lists/*

USER spark
