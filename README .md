# Real-Time Customer Support Intelligence Platform

A capstone data platform that ingests support tickets through a real Kafka broker, lands them
through a bronze/silver/gold Delta Lakehouse on real Apache Spark, gates them through a
Great-Expectations-style quality suite, and serves answers over the knowledge base through a
hybrid-search + reranking RAG pipeline — all orchestrated as a DAG with lineage events, and fully
runnable in a single Google Colab notebook.

## Architecture

```
Kafka (real broker, KRaft)          Delta Lakehouse (real Spark)
 producer → topics → consumer  →    Bronze → Silver (MERGE) → Gold
 [data-contract validated]          [schema-enforced]              │
                                                                    ▼
                                                          Quality Gate (GE-style)
                                                                    │
                                                        pass ───────┴─────── fail
                                                          │                    │
                                                          ▼                    ▼
                                              RAG Serving (hybrid +      Quarantine
                                              rerank, cited answers)    (serve skipped)
                                                          │
                                                          ▼
                                              Orchestration DAG + Lineage events (JSON)
```

## Deliverables → Rubric

| # | Deliverable |  | Module | Real infrastructure used |
|---|---|---|---|---|
|  | Ingestion — Kafka producer + consumer with schema validation | 20 | `module1_ingest` | Real Apache Kafka broker (KRaft mode, no ZooKeeper, no Docker) via `confluent-kafka`; schema validation is a Pydantic v2 **data contract** (`strict=True`, `Literal` types, `@field_validator`) |
|  | Delta Lakehouse — bronze/silver/gold with MERGE + schema enforcement | 25 | `module2_storage` | Real `SparkSession` + `delta-spark`; real `DeltaTable.merge()` upsert; explicit `StructType` schema enforced on write |
|  | RAG pipeline — chunking, embedding, vector index, hybrid search + reranking | 25 | `module4_rag_serve` | Sentence-aware chunking, ChromaDB vector index, BM25 + dense fused via Reciprocal Rank Fusion, cross-encoder reranking, cited answers (Groq LLM or extractive fallback) |
|  | Orchestration — DAG connecting all modules end-to-end | 15 | `module5_orchestrate` | Dependency-ordered task graph with a quality-gate branch (serve vs. quarantine) |
|  | Quality gate — Great Expectations-style suite + lineage events | 15 | `module3_quality` | 5 expectations mapped to real `expect_*` calls; OpenLineage-style JSON events per task transition |

## What "real" means here

This started from a mock/simulated version (in-memory Kafka, pandas+parquet standing in for
Delta) and was upgraded module-by-module:

- **Data contracts** (Day 4, Slide 12) — `TicketContract`/`KBArticleContract` are Pydantic v2
  models with `ConfigDict(strict=True)`. Invalid records are rejected by the type system itself
  (`Literal[...]` for `channel`/`priority`) instead of hand-rolled `if` checks, and violations are
  quarantined to a dead-letter list rather than silently dropped or coerced.
- **Real Spark + Delta Lake** (Day 1/2 labs) — an actual `SparkSession` configured with
  `delta-spark`, writing real Delta tables for bronze/silver/gold. Silver uses a genuine
  `DeltaTable.merge()` (`MERGE INTO` equivalent) so re-running the pipeline never duplicates rows.
  A schema-enforcement demo proves a mismatched write is rejected rather than silently widening
  the table.
- **Real Kafka** (Day 2 pattern) — an actual Apache Kafka broker (v4.3.1) running in KRaft mode
  (Kafka's ZooKeeper-free metadata mode) as a background process on `localhost:9092`. Messages are
  produced and consumed with `confluent-kafka`'s real `Producer`/`Consumer`/`AdminClient`, not an
  in-memory stand-in.

## Running it

1. Open the notebook in Google Colab.
2. **Runtime → Restart session** if you've run it before in this session.
3. **Runtime → Run all.**
4. First run takes a few minutes longer than usual — it downloads and installs PySpark's Delta
   package, installs a JDK, and downloads + formats the Kafka broker.

No Docker, no external services beyond Groq (optional) — everything else runs inside the Colab VM.

### Optional: Groq API key (for LLM-generated answers)

Without a key, the RAG step still runs and returns the top reranked chunk as an **extractive**
answer, so the pipeline is fully gradeable offline.

To enable LLM-generated answers instead:
1. In Colab, click the 🔑 **Secrets** icon in the left sidebar.
2. Add a new secret named exactly `GROQ_API_KEY`, paste your key, and enable **Notebook access**.
3. Re-run the notebook. The Groq setup cell will print `Groq client ready.`, and RAG query output
   will show `LLM Answer: ...` instead of `Extractive answer: ...`.

## Output

| Path | Contents |
|---|---|
| `./lakehouse/bronze/` | Raw ingested tickets + KB articles (Delta tables) |
| `./lakehouse/silver/` | Cleaned, contract-enforced, MERGE-upserted tickets + KB (Delta tables) |
| `./lakehouse/gold/` | `kb_serving` (feeds RAG) + `ticket_metrics` (BI aggregates), both Delta tables |
| `./lineage_events/run_<id>.json` | Audit trail — one event per DAG task transition |
| `capstone_run.log` | Full structured run log |

## Troubleshooting

- **`JAVA_GATEWAY_EXITED`** — Spark 4.x and Kafka 4.x both require Java 17+. The setup cell
  installs `openjdk-17-jdk-headless` and points `JAVA_HOME` at it automatically; if this still
  fails, restart the runtime and run all cells from the top.
- **`Package(s) not found: delta-spark`** — usually means the install cell was interrupted or run
  out of order. Re-run cells top to bottom with **Run all** rather than clicking through
  individually.
- **Kafka port bind error on a second run** — happens if you re-run the Kafka setup cell without
  restarting the runtime, since the previous broker process is still holding port `9092`. Restart
  the runtime and run all cells fresh.
- **Two JVMs at once** — Spark and Kafka each start their own JVM inside the same Colab VM. Kafka's
  heap is capped at 512MB to leave headroom for Spark; if you hit memory pressure on a constrained
  runtime, that's the first place to look.
