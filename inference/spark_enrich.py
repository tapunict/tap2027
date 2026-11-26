"""Enrich tweets with a served LLM: Spark is only an HTTP client (OpenAI-compatible API).

Pattern: mapInPandas + one client per task + bounded thread pool + structured JSON output.
Concurrency budget: running tasks x LLM_THREADS ~= server slots (--parallel / OLLAMA_NUM_PARALLEL).
"""
import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_URL = os.getenv("LLM_BASE_URL", "http://localhost:11434/v1")
MODEL = os.getenv("LLM_MODEL", "qwen2.5:0.5b")
THREADS = int(os.getenv("LLM_THREADS", "4"))
ROWS = int(os.getenv("ROWS", "200"))
INPUT = os.getenv("INPUT", "/data/training.1600000.processed.noemoticon.csv.gz")
OUTPUT = os.getenv("OUTPUT", "/tmp/tweets_llm")

SYSTEM = ("Classify the tweet. Reply ONLY with JSON: "
          '{"sentiment": "positive|negative|neutral", "topic": "<max 3 words>"}')
PROMPT_SHA = hashlib.sha256(SYSTEM.encode()).hexdigest()[:12]


def enrich(batches):
    from openai import OpenAI                     # imported on the executor
    client = OpenAI(base_url=BASE_URL, api_key=os.getenv("LLM_API_KEY", "none"),
                    timeout=60, max_retries=3)    # one client per task

    def ask(text):
        try:
            r = client.chat.completions.create(
                model=MODEL, temperature=0, seed=42, max_tokens=40,
                response_format={"type": "json_object"},
                messages=[{"role": "system", "content": SYSTEM},
                          {"role": "user", "content": text[:2000]}])
            out = json.loads(r.choices[0].message.content)
            return out.get("sentiment"), out.get("topic"), None
        except Exception as e:                    # one bad row must not kill the job
            return None, None, type(e).__name__

    with ThreadPoolExecutor(THREADS) as pool:
        for pdf in batches:
            res = list(pool.map(ask, pdf["text"]))
            pdf["sentiment"] = [r[0] for r in res]
            pdf["topic"] = [r[1] for r in res]
            pdf["llm_error"] = [r[2] for r in res]
            pdf["model"] = MODEL                  # lineage
            pdf["prompt_sha"] = PROMPT_SHA
            yield pdf


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("LLM enrichment")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "64")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    schema = "target short, id long, ts string, flag string, user string, text string"
    tweets = (spark.read.csv(INPUT, schema=schema, encoding="ISO-8859-1")
              .sample(fraction=0.001, seed=42)          # ~1,600 rows
              .orderBy(F.rand(42))                      # the file is sorted by label!
              .select("id", "target", "text").limit(ROWS)
              .repartition(2))

    out_schema = ("id long, target short, text string, sentiment string, topic string, "
                  "llm_error string, model string, prompt_sha string")

    t0 = time.time()
    tweets.mapInPandas(enrich, schema=out_schema).write.mode("overwrite").parquet(OUTPUT)
    elapsed = time.time() - t0

    res = spark.read.parquet(OUTPUT)
    print(f"{ROWS} rows in {elapsed:.1f}s -> {ROWS / elapsed:.2f} rows/s via {BASE_URL} ({MODEL})")
    res.groupBy("sentiment").count().show()
    res.groupBy("llm_error").count().show()
    # quick sanity check against Sentiment140 labels (0 = negative, 4 = positive)
    res.selectExpr("CASE target WHEN 4 THEN 'positive' ELSE 'negative' END AS label", "sentiment") \
       .groupBy("label", "sentiment").count().orderBy("label", "sentiment").show()
    res.select("text", "sentiment", "topic").show(10, truncate=60)
    spark.stop()
