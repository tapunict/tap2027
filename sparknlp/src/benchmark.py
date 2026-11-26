"""Accuracy and speed of Spark NLP sentiment models on the 359 hand-labelled Sentiment140 tweets.

cd sparknlp
docker run --rm -it -e SPARK_LOG_LEVEL=WARN \
  -v sparknlp-ivy-cache:/root/.ivy2.5.2 -v sparknlp-models:/root/cache_pretrained \
  -v ./src:/usr/src/app -v ./models:/models -v ../spark/dataset:/data tap:sparknlp benchmark.py
"""
import os
import time

import sparknlp
from pyspark.ml import Pipeline
from pyspark.sql import functions as F
from sparknlp.annotator import (DistilBertForSequenceClassification,
                                RoBertaForSequenceClassification, Tokenizer)
from sparknlp.base import DocumentAssembler

os.environ["IVY_LOG_LEVEL"] = "error"
spark = sparknlp.start(memory="8G")
spark.sparkContext.setLogLevel("ERROR")

schema = "target short, id long, ts string, flag string, user string, text string"
tweets = (spark.read.csv("/data/testdata.manual.2009.06.14.csv", schema=schema, encoding="ISO-8859-1")
          .filter("target != 2")                                   # drop the neutral tweets
          .withColumn("label", F.when(F.col("target") == 4, "positive").otherwise("negative"))
          .select("text", "label")
          .cache())
print("hand-labelled tweets:", tweets.count())

document = DocumentAssembler().setInputCol("text").setOutputCol("document")

# Spark NLP default tokenizer keeps "don't" and "I'm" as single tokens
default_tokenizer = Tokenizer().setInputCols(["document"]).setOutputCol("token")
# BERT-like tokenizer: every punctuation char is a token -> "don't" -> [don, ', t] as in Hugging Face
bert_tokenizer = (Tokenizer().setInputCols(["document"]).setOutputCol("token")
                  .setInfixPatterns(["([\\p{L}\\p{N}]+)([^\\s\\p{L}\\p{N}])(.*)",
                                     "([^\\s\\p{L}\\p{N}])(.*)"]))


def distilbert(case_sensitive):
    return (DistilBertForSequenceClassification.pretrained("distilbert_sequence_classifier_sst2", "en")
            .setCaseSensitive(case_sensitive))   # the model is *uncased*: it must see lowercase text


candidates = [
    ("DistilBERT SST-2, default settings", default_tokenizer, distilbert(True)),
    ("DistilBERT SST-2, as trained (uncased + BERT tokens)", bert_tokenizer, distilbert(False)),
    ("Twitter RoBERTa", default_tokenizer,
     RoBertaForSequenceClassification.pretrained("twitter_roberta_base_sentiment_latest", "en")),
]

# Our own ONNX imports (export_onnx.sh + onnx_import.py), when present in ./models
if os.path.exists("/models/distilbert_sst2_spark_nlp"):
    candidates.append(("DistilBERT SST-2, our ONNX import", bert_tokenizer,
                       DistilBertForSequenceClassification.load("/models/distilbert_sst2_spark_nlp")
                       .setCaseSensitive(False)))
if os.path.exists("/models/roberta_twitter_onnx/model.onnx"):
    candidates.append(("Twitter RoBERTa, our ONNX import", default_tokenizer,
                       RoBertaForSequenceClassification.loadSavedModel("/models/roberta_twitter_onnx", spark)))

results = []
for name, tokenizer, clf in candidates:
    clf = clf.setInputCols(["document", "token"]).setOutputCol("class").setBatchSize(32)
    model = Pipeline(stages=[document, tokenizer, clf]).fit(tweets)
    model.transform(tweets.limit(8)).collect()                     # warm-up: load the model once
    t0 = time.time()
    pred = (model.transform(tweets)
            # scores map, keys lowercased: {negative, positive} or {negative, neutral, positive}
            .withColumn("s", F.transform_keys(F.col("class.metadata")[0], lambda k, v: F.lower(k)))
            # 3-class models: compare only positive vs negative
            .withColumn("pred", F.when(F.col("s")["positive"].cast("double") >
                                       F.col("s")["negative"].cast("double"), "positive")
                                 .otherwise("negative"))
            .select("label", "pred").cache())
    acc = pred.filter("label = pred").count() / pred.count()
    secs = time.time() - t0
    results.append((name, acc, secs / pred.count() * 1000))

print(f"\n{'model':55} {'accuracy':>9} {'s / 1,000 tweets':>17}")
for name, acc, s1000 in results:
    print(f"{name:55} {acc:9.3f} {s1000:17.1f}")
spark.stop()
