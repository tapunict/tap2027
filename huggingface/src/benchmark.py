"""Accuracy and speed of Hugging Face models in a Pandas UDF on the 359 hand-labelled Sentiment140 tweets.

cd huggingface
docker run --rm -it -v ./src:/opt/spark/work-dir -v ../spark/dataset:/data \
  -v huggingface-cache:/opt/spark/.cache/huggingface -v ../sparknlp/models:/models:ro \
  tap:sparkhf /opt/spark/bin/spark-submit benchmark.py

The ONNX rows appear when the exports exist (cd ../sparknlp && ./export_onnx.sh, see the Spark NLP notebook).

On an NVIDIA GPU: same command with  --gpus all  and the image  tap:sparkhf-gpu  (see Dockerfile)
"""
import time
from typing import Iterator

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

import os

MODELS = {
    "DistilBERT SST-2": "distilbert/distilbert-base-uncased-finetuned-sst-2-english",
    "Twitter RoBERTa": "cardiffnlp/twitter-roberta-base-sentiment-latest",
}
# Same models exported to ONNX by sparknlp/export_onnx.sh: run by ONNX Runtime instead of PyTorch
ONNX = {
    "DistilBERT SST-2, ONNX Runtime": "/models/distilbert_sst2_onnx",
    "Twitter RoBERTa, ONNX Runtime": "/models/roberta_twitter_onnx",
}


def make_udf(model_id):
    @pandas_udf("string")
    def sentiment(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        import torch
        from transformers import pipeline                 # imported on the executor
        if model_id.startswith("/"):                      # local ONNX export -> ONNX Runtime (CPU)
            from optimum.onnxruntime import ORTModelForSequenceClassification
            from transformers import AutoTokenizer
            clf = pipeline("text-classification", top_k=None,
                           model=ORTModelForSequenceClassification.from_pretrained(model_id),
                           tokenizer=AutoTokenizer.from_pretrained(model_id))
        else:
            device = 0 if torch.cuda.is_available() else -1  # GPU if this worker sees one
            # the pipeline brings the model's *own* tokenizer: same pre-processing as in training
            clf = pipeline("text-classification", model=model_id, top_k=None, device=device)
        for texts in batches:
            out = clf(texts.tolist(), batch_size=32, truncation=True)
            # 3-class models (negative/neutral/positive): compare only positive vs negative
            scores = [{d["label"].lower(): d["score"] for d in o} for o in out]
            yield pd.Series(["positive" if s["positive"] > s["negative"] else "negative" for s in scores])
    return sentiment


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("HF benchmark")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "256")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    schema = "target short, id long, ts string, flag string, user string, text string"
    tweets = (spark.read.csv("/data/testdata.manual.2009.06.14.csv", schema=schema, encoding="ISO-8859-1")
              .filter("target != 2")                               # drop the neutral tweets
              .withColumn("label", F.when(F.col("target") == 4, "positive").otherwise("negative"))
              .select("text", "label")
              .repartition(2)                                      # 2 tasks -> 2 Python workers
              .cache())
    n = tweets.count()
    import torch
    print("hand-labelled tweets:", n, "- device:", torch.cuda.get_device_name(0) if torch.cuda.is_available() else "CPU")

    results = []
    models = dict(MODELS)
    models.update({k: v for k, v in ONNX.items() if os.path.exists(f"{v}/model.onnx")})
    for name, model_id in models.items():
        udf = make_udf(model_id)
        tweets.limit(8).select(udf("text")).collect()              # warm-up: download the model once
        t0 = time.time()
        pred = tweets.withColumn("pred", udf("text")).cache()
        acc = pred.filter("label = pred").count() / n
        results.append((name, acc, (time.time() - t0) / n * 1000))

    print(f"\n{'model':32} {'accuracy':>9} {'s / 1,000 tweets':>17}")
    for name, acc, s1000 in results:
        print(f"{name:32} {acc:9.3f} {s1000:17.1f}")
    spark.stop()
