"""Bring a Hugging Face model exported to ONNX (see ../export_onnx.sh) into Spark NLP, in two steps.

Step 2 (--import): read model.onnx with loadSavedModel and save it in Spark NLP format (slow, once)
Step 3 (default):  load the saved annotator and use it in a pipeline (fast, every time)

docker run --rm -it -e SPARK_LOG_LEVEL=WARN \
  -v sparknlp-ivy-cache:/root/.ivy2.5.2 -v sparknlp-models:/root/cache_pretrained \
  -v ./src:/usr/src/app -v ./models:/models tap:sparknlp onnx_import.py [--import]
"""
import argparse
import os
import sys

import sparknlp
from pyspark.ml import Pipeline
from sparknlp.annotator import DistilBertForSequenceClassification, Tokenizer
from sparknlp.base import DocumentAssembler

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("--import", dest="do_import", action="store_true",
                    help="step 2: convert models/distilbert_sst2_onnx and save it in Spark NLP format")
args = parser.parse_args()

os.environ["IVY_LOG_LEVEL"] = "error"

ONNX_DIR = "/models/distilbert_sst2_onnx"          # output of export_onnx.sh
SPARKNLP_DIR = "/models/distilbert_sst2_spark_nlp"   # Spark NLP format, reusable

if not args.do_import and not os.path.exists(SPARKNLP_DIR):
    sys.exit(f"{SPARKNLP_DIR} not found: run step 2 first with  onnx_import.py --import")

spark = sparknlp.start(memory="8G")
spark.sparkContext.setLogLevel("ERROR")
print("Spark NLP", sparknlp.version(), "- Apache Spark", spark.version)

if args.do_import:
    # ---- Step 2: import ------------------------------------------------------------------------
    # loadSavedModel detects model.onnx and uses the ONNX Runtime engine inside the JVM
    clf = DistilBertForSequenceClassification.loadSavedModel(ONNX_DIR, spark)
    print("Engine:", clf.getEngine(), "- labels:", clf.getClasses())
    # Save it once in Spark NLP format: from now on it is a normal annotator
    clf.write().overwrite().save(SPARKNLP_DIR)
    print("Saved Spark NLP model to", SPARKNLP_DIR)
    spark.stop()
    sys.exit(0)

# ---- Step 3: use it as a normal annotator -------------------------------------------------------
document = DocumentAssembler().setInputCol("text").setOutputCol("document")
# BERT-like tokens ("don't" -> [don, ', t]), as the model saw them in training
token = (Tokenizer().setInputCols(["document"]).setOutputCol("token")
         .setInfixPatterns(["([\\p{L}\\p{N}]+)([^\\s\\p{L}\\p{N}])(.*)", "([^\\s\\p{L}\\p{N}])(.*)"]))
clf = (DistilBertForSequenceClassification.load(SPARKNLP_DIR)
       .setInputCols(["document", "token"])
       .setOutputCol("class")
       .setCaseSensitive(False)
       .setBatchSize(16))

pipeline = Pipeline(stages=[document, token, clf])
data = spark.createDataFrame([["This lesson is not bad at all"],
                              ["I don't hate this lesson"],
                              ["Waiting for the 2 a.m. bus again"],
                              ["Spark NLP runs ONNX models without Python on the executors"]]).toDF("text")

(pipeline.fit(data).transform(data)
 .selectExpr("text", "class.result[0] AS label", "class.metadata[0] AS scores")
 .show(truncate=False))

spark.stop()
