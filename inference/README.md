# Local inference lab (TAP 2026/2027)

Companion code for [doc/Local Inference.ipynb](../doc/Local%20Inference.ipynb).

| File | Purpose |
|---|---|
| `docker-compose.yml` | llama.cpp server, Ollama, vLLM (`--profile gpu`), Spark client job (`--profile job`) |
| `docker-compose.gpu.yml` | NVIDIA GPU override: CUDA build of llama.cpp, GPU access for llama.cpp and Ollama |
| `sentiment_eval.py` | zero-shot sentiment on the 359 hand-labelled Sentiment140 tweets |
| `Modelfile` | Ollama custom model `tap-assistant` |
| `bench.py` | TTFT / tokens/s / throughput vs concurrency for any OpenAI-compatible server |
| `spark_enrich.py` | Spark `mapInPandas` enrichment calling the served model |
| `Dockerfile` | Spark 4.3 image with the `openai` client (no model inside) |

```bash
docker compose up -d ollama llamacpp                                              # CPU
# docker compose -f docker-compose.yml -f docker-compose.gpu.yml up -d ollama llamacpp   # NVIDIA GPU
docker compose exec ollama ollama pull qwen2.5:0.5b
pip install openai && python bench.py --concurrency 1 4 8
docker compose run --rm spark
```
