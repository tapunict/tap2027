"""Hugging Face sentiment analysis on Spark: three ways to run a transformer in Python workers.

CPU:
docker build -t tap:sparkhf .
docker run --rm -it -v ./src:/opt/spark/work-dir -v huggingface-cache:/opt/spark/.cache/huggingface \
  tap:sparkhf /opt/spark/bin/spark-submit sentiment.py

NVIDIA GPU (CUDA build of torch + --gpus all), the same script picks the GPU automatically:
docker build --build-arg TORCH_INDEX=cu128 -t tap:sparkhf-gpu .
docker run --rm -it --gpus all -v ./src:/opt/spark/work-dir -v huggingface-cache:/opt/spark/.cache/huggingface \
  tap:sparkhf-gpu /opt/spark/bin/spark-submit sentiment.py
"""
from typing import Iterator

import numpy as np
import pandas as pd
from pyspark.ml.functions import predict_batch_udf
from pyspark.sql import SparkSession
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

MODEL = "distilbert/distilbert-base-uncased-finetuned-sst-2-english"
# A StructType, not the DDL string "label string, score double": parsing DDL needs an active
# SparkSession (Spark 4.x), and these UDFs are defined at import time, before the session exists
RESULT = StructType([StructField("label", StringType()), StructField("score", DoubleType())])


def load_pipeline():
    # Imported here so the driver does not need to load torch
    import torch
    from transformers import pipeline
    # GPU if this worker sees one (CUDA torch build + docker --gpus all), otherwise CPU.
    # Every Python worker loads its own copy of the model on the same GPU: fine for a small model.
    device = 0 if torch.cuda.is_available() else -1          # 0 = first GPU, -1 = CPU
    print("Hugging Face pipeline on", torch.cuda.get_device_name(0) if device == 0 else "CPU", flush=True)
    return pipeline("sentiment-analysis", model=MODEL, device=device)


# --- 1. Pandas UDF + lazy global model (one load per Python worker) ---------------------------
_clf = None


def get_clf():
    global _clf
    if _clf is None:
        _clf = load_pipeline()
    return _clf


@pandas_udf(RESULT)
def hf_sentiment(texts: pd.Series) -> pd.DataFrame:
    return pd.DataFrame(get_clf()(texts.tolist(), batch_size=32, truncation=True))


# --- 2. Iterator Pandas UDF (explicit setup once per task) -------------------------------------
@pandas_udf(RESULT)
def hf_sentiment_iter(batches: Iterator[pd.Series]) -> Iterator[pd.DataFrame]:
    clf = load_pipeline()
    for texts in batches:
        yield pd.DataFrame(clf(texts.tolist(), batch_size=32, truncation=True))


# --- 3. predict_batch_udf (official helper, Spark >= 3.4) ---------------------------------------
def make_predict_fn():
    clf = load_pipeline()

    def predict(texts: np.ndarray) -> dict:
        out = clf(texts.tolist(), truncation=True)
        return {"label": np.array([o["label"] for o in out]),
                "score": np.array([o["score"] for o in out])}
    return predict


sentiment_udf = predict_batch_udf(make_predict_fn, return_type=RESULT, batch_size=64)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Sentiment HF").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.createDataFrame([("I hate Spark",),
                                ("This lesson is not boring at all",),
                                ("Waiting for the 2 a.m. bus again",)], ["text"]) \
        .repartition(2)   # default = one partition per core, and each task would load its own model copy

    print("1. pandas_udf + lazy model")
    df.withColumn("s", hf_sentiment("text")).select("text", "s.*").show(truncate=False)

    print("2. iterator pandas_udf")
    df.withColumn("s", hf_sentiment_iter("text")).select("text", "s.*").show(truncate=False)

    print("3. predict_batch_udf")
    df.withColumn("s", sentiment_udf("text")).select("text", "s.*").show(truncate=False)

    spark.stop()
