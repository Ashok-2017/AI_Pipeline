"""The pipeline as Dagster assets.

    raw_tickets → cleaned → featurized → embedded → summarised → enriched
    (ingest)      (ELT)      (CPU)        (GPU)       (LLM API)    (serve)

EVERYTHING HERE ALREADY RUNS — but the three heavy steps (featurized, embedded,
summarised) run SEQUENTIALLY, in this one process. There is NO Ray here at all.

Your job (see README): stand up a Ray cluster in docker-compose, then run the three
heavy steps on it — ideally as ONE job — within the constraints in config.yaml
(GPU slots / LLM concurrency cap). The cheap steps (raw_tickets, cleaned, enriched)
stay in-process; don't put them on Ray.

Run size is `EXERCISE_N` (env), so N=200 vs N=10,000 needs no code change.
"""
import os

import dagster as dg
from dagster import AssetExecutionContext
import ray

from data import make_tickets
from mocks import RateLimitError, cpu_featurize, gpu_embed, llm_summarise


def _n() -> int:
    return int(os.environ.get("EXERCISE_N", "200"))


# ── given: ingest (stays in-process) ─────────────────────────────────────────
@dg.asset
def raw_tickets(context: AssetExecutionContext) -> list[dict]:
    tickets = make_tickets(_n())
    context.add_output_metadata({"count": len(tickets)})
    return tickets


# ── given: ELT (stays in-process) ────────────────────────────────────────────
@dg.asset
def cleaned(context: AssetExecutionContext, raw_tickets: list[dict]) -> list[dict]:
    rows = [{**t, "text": " ".join(t["body"].split())} for t in raw_tickets]
    context.add_output_metadata({"count": len(rows)})
    return rows


# ── ⬅ TODO: CPU compute. Serial today — run on Ray (scales with worker cores).
#    Watch task granularity: 10k one-ticket tasks = overhead. Chunk the work.

BATCH_SIZE = 100

@ray.remote(num_cpus=1)

@dg.asset
def featurized(context: AssetExecutionContext, cleaned: list[dict]) -> list[dict]:
    for r in cleaned:
        r["features"] = cpu_featurize(r["text"])
    return cleaned

def chunked(data, size):
    for i in range(0, len(data), size):
        yield data[i:i + size]

batches = list(chunked(all_tickets, BATCH_SIZE))
futures = [featurized.remote(batch) for batch in batches]
featurized_results = ray.get(futures)



# ── ⬅ TODO: GPU inference. Serial, batch-of-1 today. Run on Ray, REQUEST the
#    scarce `gpu_slot` resource (config: only 2 exist) and batch sensibly.

@ray.remote(resources={"gpu_slot": 2})

@dg.asset
def embedded(context: AssetExecutionContext, featurized: list[dict]) -> list[dict]:
    for r in featurized:
        r["embedding"] = gpu_embed([r["text"]])[0]
    return featurized

EMBED_BATCH_SIZE = 256

embed_batches = list(chunked(featurized_results,EMBED_BATCH_SIZE))
embed_futures = [embedded.remote(batch) for batch in embed_batches]

embeded_results = ray.get(embed_futures)



# ── ⬅ TODO: LLM API. Serial today. Run on Ray, bound concurrency to the cap
#    (the API 429s past 8 in flight) and retry transient 429s with backoff.

import time, random, requests

MAX_RETRIES = 5
BASE_DELAY = 1

def call_llm_api(payload):
    response = requests.post("ray://ray-head:6379/llm", json=payload) 
    if response.status_code == 429:
        raise RuntimeError("RATE_LIMIT")
    elif response.status_code >= 500:
         raise RuntimeError("SERVER_ERROR")

    response.raise_for_status()
    return response.json()

@ray.remote(resources={"llm_slot:1"}) 
def llm_task(payload):
    delay = BASE_DELAY

    for attempt in range(MAX_RETRIES):
        try:
            return call_llm_api(payload)
        except RuntimeError as e:
            if "RATE_LIMIT" in str(e) or "SERVER_ERROR" in str(e):
                if attempt == MAX_RETRIES - 1:
                    raise

                sleep_time = delay * (2 ** attempt) + random.uniform(0, 0.5)
                time.sleep(sleep-time)
            else: 
                raise 

MAX_INFLIGHT = 16

results = []
inflight = []

for payload in inputs:
    if len(inflight) >= MAX_INFLIGHT:
         done, inflight = ray.wait(inflight, num_returns=1)
         results.extend(ray.get(done))
    inflight.append(llm_task.remote(payload))
results.extend(ray.get(inflight))    


@dg.asset
def summarised(context: AssetExecutionContext, embedded: list[dict]) -> list[dict]:
    failed = 0
    for r in embedded:
        try:
            r["summary"] = llm_summarise(r["text"])
        except RateLimitError:
            r["summary"] = {"error": "rate limited"}
            failed += 1
    context.add_output_metadata({"failed": failed})
    return embedded


# ── given: serve (stays in-process) ──────────────────────────────────────────
@dg.asset
def enriched(context: AssetExecutionContext, summarised: list[dict]) -> None:
    failed = sum(1 for r in summarised if "error" in r.get("summary", {}))
    context.add_output_metadata(
        {"tickets": len(summarised), "enriched": len(summarised) - failed, "failed": failed}
    )

@dg.asset
def my_asset(context, ray_cluster):
    @ray.remote
    def f(x):
        return x * 2
    futures = [f.remote() for i in range(10)]
    results = ray.get(futures)
    return results        
