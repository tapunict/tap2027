"""Sentiment analysis with a pretrained transformer from the Spark NLP Models Hub.

Step 1 (default):  Spark NLP default settings
Step 2 (--fixed):  the pre-processing the model was trained with (uncased + BERT-like tokens)
--both:            the two runs one after the other

docker run --rm -it -p 4040:4040 -e SPARK_LOG_LEVEL=WARN \
  -v sparknlp-ivy-cache:/root/.ivy2.5.2 -v sparknlp-models:/root/cache_pretrained \
  -v ./src:/usr/src/app -v ./models:/models tap:sparknlp sentiment.py [--fixed | --both]
"""
import argparse
import os

import sparknlp
from pyspark.ml import Pipeline
from sparknlp.annotator import DistilBertForSequenceClassification, Tokenizer
from sparknlp.base import DocumentAssembler

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
mode = parser.add_mutually_exclusive_group()
mode.add_argument("--fixed", action="store_true", help="only the settings the model was trained with")
mode.add_argument("--both", action="store_true", help="default settings, then the fixed ones")
args = parser.parse_args()

os.environ["IVY_LOG_LEVEL"] = "error"

# start() also accepts gpu=True, apple_silicon=True, memory="16G"
spark = sparknlp.start(memory="8G")
spark.sparkContext.setLogLevel("ERROR")
print("Spark NLP", sparknlp.version(), "- Spark", spark.version)

document = DocumentAssembler().setInputCol("text").setOutputCol("document")

# Spark NLP default tokenizer keeps "don't" and "I'm" as single tokens
default_tokenizer = Tokenizer().setInputCols(["document"]).setOutputCol("token")
# BERT-like tokenizer: every punctuation char is a token -> "don't" -> [don, ', t]
bert_tokenizer = (Tokenizer().setInputCols(["document"]).setOutputCol("token")
                  .setInfixPatterns(["([\\p{L}\\p{N}]+)([^\\s\\p{L}\\p{N}])(.*)",
                                     "([^\\s\\p{L}\\p{N}])(.*)"]))

# DistilBERT fine-tuned on SST-2 (movie-review sentences and phrases), 2 classes
sst2 = (DistilBertForSequenceClassification.pretrained("distilbert_sequence_classifier_sst2", "en")
        .setInputCols(["document", "token"])
        .setOutputCol("class"))

data = spark.createDataFrame([["This lesson is not bad at all"],
                              ["I don't hate this lesson"],
                              ["Not bad for a Monday morning"],
                              ["I'm not happy with this lesson"]]).toDF("text")

runs = {"default": ("Spark NLP defaults", default_tokenizer, True),
        "fixed": ("As the model was trained: uncased + BERT tokens", bert_tokenizer, False)}
selected = ["default", "fixed"] if args.both else ["fixed"] if args.fixed else ["default"]

for title, tokenizer, case_sensitive in (runs[k] for k in selected):
    sst2.setCaseSensitive(case_sensitive)
    pipeline = Pipeline(stages=[document, tokenizer, sst2])
    print(f"\n=== {title} ===")
    (pipeline.fit(data).transform(data)          # fit() trains nothing: all stages are models
     .selectExpr("text", "token.result AS tokens", "class.result[0] AS label",
                 "round(cast(class.metadata[0]['POSITIVE'] AS double), 3) AS p_positive")
     .show(truncate=False))

spark.stop()
