"""Agent Builder + a local LLM (Ollama): does the agent call its tools?

Creates an OpenAI-compatible connector to Ollama, asks Agent Builder one
question about the index `course-semantic` (Kibana lesson), and reports
time, prompt size vs context, tools called, and CPU/GPU placement.

Prerequisites (Kibana lesson): Kibana + Elasticsearch on the `tap` network,
trial license, index `course-semantic`; Ollama from ../inference, e.g.
  OLLAMA_CONTEXT_LENGTH=16384 OLLAMA_NUM_PARALLEL=1 docker compose up -d ollama

Usage:
  python agent_builder_bench.py --model qwen3:4b
  python agent_builder_bench.py --model qwen3:4b --agent course   # 3 tools only
Results are appended to agent_builder_results.jsonl.
"""
import argparse, json, re, subprocess, time, urllib.request, urllib.error, base64

KIBANA = "http://localhost:5601"
OLLAMA = "http://localhost:11434"
AUTH = "Basic " + base64.b64encode(b"elastic:tap-elasticsearch").decode()
QUESTION = ("Search the index course-semantic: how does a Spark streaming "
            "job resume after a crash? Name the source notebook.")
EXPECTED = "checkpoint"           # word the correct answer must contain
COURSE_TOOLS = ["platform.core.search", "platform.core.get_index_mapping",
                "platform.core.execute_esql"]


def call(method, url, body=None, timeout=900):
    headers = {"Content-Type": "application/json", "kbn-xsrf": "bench"}
    if url.startswith(KIBANA):
        headers["Authorization"] = AUTH
    req = urllib.request.Request(url, method=method, headers=headers,
                                 data=json.dumps(body).encode() if body else None)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")
    except TimeoutError:
        return 0, {"status": "error", "message": f"no answer in {timeout} s"}


def connector(model):
    """Reuse or create the connector `ollama-<model>`."""
    name = f"ollama-{model}"
    _, conns = call("GET", f"{KIBANA}/api/actions/connectors")
    for c in conns:
        if c["name"] == name:
            return c["id"]
    _, c = call("POST", f"{KIBANA}/api/actions/connector", {
        "name": name, "connector_type_id": ".gen-ai",
        "config": {"apiProvider": "Other", "defaultModel": model,
                   "apiUrl": "http://ollama:11434/v1/chat/completions"},
        "secrets": {"apiKey": "unused"}})              # Ollama ignores it
    return c["id"]


def agent(kind):
    """'default' = Elastic AI Agent (all tools); 'course' = 3 tools only."""
    if kind == "default":
        return "elastic-ai-agent"
    status, _ = call("GET", f"{KIBANA}/api/agent_builder/agents/course-agent")
    if status == 404:
        call("POST", f"{KIBANA}/api/agent_builder/agents", {
            "id": "course-agent", "name": "Course agent",
            "description": "Answers questions on the TAP course indices.",
            "configuration": {
                "instructions": "Answer only from the index course-semantic. "
                                "Always search it first and cite the source field.",
                "tools": [{"tool_ids": COURSE_TOOLS}],
                "enable_elastic_capabilities": False}})
    return "course-agent"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", required=True)
    ap.add_argument("--agent", choices=["default", "course"], default="default")
    ap.add_argument("--question", default=QUESTION)
    args = ap.parse_args()

    # Warm-up: load the model first, so the run does not measure the load.
    t0 = time.time()
    call("POST", f"{OLLAMA}/api/generate", {"model": args.model, "prompt": "hi", "stream": False,
                                            "options": {"num_predict": 1}})
    load_s = time.time() - t0

    conn, agent_id = connector(args.model), agent(args.agent)
    t0 = time.time()
    status, r = call("POST", f"{KIBANA}/api/agent_builder/converse", {
        "agent_id": agent_id, "connector_id": conn, "input": args.question})
    elapsed = time.time() - t0

    _, ps = call("GET", f"{OLLAMA}/api/ps")
    m = next((x for x in ps["models"] if x["name"].startswith(args.model)),
             {"size": 0, "size_vram": 0, "context_length": None})  # unloaded
    gpu = round(100 * m["size_vram"] / m["size"]) if m["size"] else None
    usage = r.get("model_usage", {})
    tools = [s["tool_id"] for s in r.get("steps", []) if "tool_id" in s]
    # Ollama logs when it cuts a prompt longer than the context allows
    logs = subprocess.run(["docker", "logs", "--since", f"{int(elapsed) + 5}s",
                           "ollama"], capture_output=True, text=True).stderr
    cut = re.findall(r'truncating input prompt" limit=(\d+) prompt=(\d+)', logs)
    answer = r.get("response", {}).get("message", "") or r.get("message", "")
    row = {
        "model": args.model, "agent": args.agent, "http": status,
        "status": r.get("status", "error"), "seconds": round(elapsed),
        "load_seconds": round(load_s), "context": m["context_length"],
        "prompt_tokens": usage.get("input_tokens"),
        "truncated": [f"{p}->{l}" for l, p in cut],
        "llm_calls": usage.get("llm_calls"), "tools": tools,
        "correct": EXPECTED in answer.lower(),
        "memory_gb": round(m["size"] / 1e9, 1), "gpu_percent": gpu,
        "answer": answer[:300],
    }
    print(json.dumps(row, indent=1, ensure_ascii=False))
    with open("agent_builder_results.jsonl", "a") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
