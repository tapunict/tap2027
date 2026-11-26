"""Zero-shot sentiment with a served LLM on the 359 hand-labelled Sentiment140 tweets.

Same client pattern as spark_enrich.py (mapInPandas + bounded thread pool), but a binary prompt
so the result is comparable with TF-IDF, Spark NLP and the Hugging Face UDF.

docker compose up -d ollama && docker compose exec ollama ollama pull qwen2.5:0.5b
docker compose run --rm spark /opt/spark/bin/spark-submit --master local[2] sentiment_eval.py
"""
import os
import time
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_URL = os.getenv("LLM_BASE_URL", "http://localhost:11434/v1")
MODEL = os.getenv("LLM_MODEL", "qwen2.5:0.5b")
THREADS = int(os.getenv("LLM_THREADS", "4"))
INPUT = os.getenv("INPUT", "/data/testdata.manual.2009.06.14.csv")

SYSTEM = ("You are a sentiment classifier for tweets. Decide if the author's sentiment is positive or negative. "
          "Reply with exactly one word: positive or negative.")


def classify(batches):
    from openai import OpenAI                     # imported on the executor
    client = OpenAI(base_url=BASE_URL, api_key=os.getenv("LLM_API_KEY", "none"), timeout=120, max_retries=3)

    def ask(text):
        r = client.chat.completions.create(
            model=MODEL, temperature=0, max_tokens=3,
            messages=[{"role": "system", "content": SYSTEM}, {"role": "user", "content": text}])
        answer = r.choices[0].message.content.strip().lower()
        # anything else ("neutral", "mixed", ...) is kept: it counts as an error
        return "positive" if answer.startswith("pos") else "negative" if answer.startswith("neg") else answer

    with ThreadPoolExecutor(THREADS) as pool:
        for pdf in batches:
            pdf["pred"] = list(pool.map(ask, pdf["text"]))
            yield pdf


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("LLM sentiment eval")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "64")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    schema = "target short, id long, ts string, flag string, user string, text string"
    tweets = (spark.read.csv(INPUT, schema=schema, encoding="ISO-8859-1")
              .filter("target != 2")                               # drop the neutral tweets
              .withColumn("label", F.when(F.col("target") == 4, "positive").otherwise("negative"))
              .select("text", "label")
              .repartition(2))

    t0 = time.time()
    pred = tweets.mapInPandas(classify, schema="text string, label string, pred string").cache()
    n = pred.count()
    elapsed = time.time() - t0
    acc = pred.filter("label = pred").count() / n
    print(f"{MODEL}: accuracy {acc:.3f} on {n} tweets, {elapsed / n * 1000:.1f} s / 1,000 tweets via {BASE_URL}")
    pred.groupBy("pred").count().show()                            # any answer that is not positive/negative?
    spark.stop()
