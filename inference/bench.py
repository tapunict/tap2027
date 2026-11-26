"""Tiny latency/throughput benchmark for any OpenAI-compatible server.

python bench.py --base-url http://localhost:8080/v1  --model qwen-0.5b    --concurrency 1 4 8
python bench.py --base-url http://localhost:11434/v1 --model qwen2.5:0.5b --concurrency 1 4 8
"""
import argparse
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

from openai import OpenAI

PROMPT = "Explain in about 80 words what Apache Kafka consumer groups are."


def one_request(client, model, max_tokens):
    t0 = time.perf_counter()
    ttft, chunks = None, 0
    stream = client.chat.completions.create(
        model=model, stream=True, max_tokens=max_tokens, temperature=0,
        messages=[{"role": "user", "content": PROMPT}])
    for chunk in stream:
        if chunk.choices and chunk.choices[0].delta.content:
            if ttft is None:
                ttft = time.perf_counter() - t0
            chunks += 1
    total = time.perf_counter() - t0
    ttft = ttft or total
    return ttft, chunks, total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://localhost:11434/v1")
    ap.add_argument("--model", default="qwen2.5:0.5b")
    ap.add_argument("--concurrency", type=int, nargs="+", default=[1, 4, 8])
    ap.add_argument("--requests", type=int, default=16)
    ap.add_argument("--max-tokens", type=int, default=128)
    a = ap.parse_args()

    client = OpenAI(base_url=a.base_url, api_key="none", timeout=300)
    one_request(client, a.model, 8)                        # warm-up (loads the model)

    print(f"{'conc':>4} | {'TTFT p50 ms':>11} | {'tok/s per req':>13} | {'total tok/s':>11}")
    for c in a.concurrency:
        t0 = time.perf_counter()
        with ThreadPoolExecutor(c) as pool:
            res = list(pool.map(lambda _: one_request(client, a.model, a.max_tokens), range(a.requests)))
        wall = time.perf_counter() - t0
        ttfts = [r[0] for r in res]
        per_req = [r[1] / max(r[2] - r[0], 1e-6) for r in res]
        total_tokens = sum(r[1] for r in res)
        print(f"{c:>4} | {statistics.median(ttfts) * 1000:>11.0f} | "
              f"{statistics.median(per_req):>13.1f} | {total_tokens / wall:>11.1f}")


if __name__ == "__main__":
    main()
