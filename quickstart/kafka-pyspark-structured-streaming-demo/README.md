# Kafka + PySpark Structured Streaming + MLlib

This quickstart trains the `PipelineModel` from
`tap2027/spark/code/sentiment_analysis_model.py` on the Sentiment140 dataset, then
streams Kafka messages through the same model and prints the predicted sentiment.

Start the broker, train the model, create the `tap` topic, and start Spark:

```bash
cd tap2027/quickstart/kafka-pyspark-structured-streaming-demo
docker compose up --build
```

Training the first time processes 1.6 million tweets and can take several minutes.
The resulting MLlib model is stored in the `sentiment-model` Docker volume at
`/opt/tap/models/sentitap`; it is not committed as a large binary artifact.

In another terminal, send plain-text messages:

```bash
docker compose exec broker \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server broker:9092 \
  --topic tap
```

Then enter one message per line, for example:

```text
I love Apache Spark and Kafka!
This service is terrible and I am very disappointed.
```

The streaming output contains the original timestamp and text plus
`sentiment_class` (`0` or `4`) and the readable `sentiment` label.

To retrain the model after changing `sentiment_analysis_model.py`:

```bash
FORCE_MODEL_TRAINING=1 docker compose run --rm train-model
```

To stop the quickstart and remove the saved model:

```bash
docker compose down --volumes
```
