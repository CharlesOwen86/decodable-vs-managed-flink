# Decodable vs Amazon Managed Service for Apache Flink (MSF)

Same **clickstream + IoT** JSON as [`amazon-managed-flink`](../amazon-managed-flink), two processing paths on this PC:

1. **MSF analogue** — Python event-time aggregator (`compare/windows.py`), the DataStream-shaped job from the second half of the video (filters, 60s tumble, 30s watermark, five sinks).
2. **Decodable analogue** — Flink SQL files under `sql/` plus `compare/sql_runner.py` (sqlite, optional duckdb). `UNION ALL`, filters, **TUMBLE** as unix-epoch buckets, **HOP** as overlapping buckets.

No Decodable account, no Flink cluster, no Kinesis. Terraform for S3 / Kinesis / MSF is **off** until you flip flags.

This repository recreates the architecture from CodeWithYu’s [Decodable vs AWS Managed Service for Apache Flink (MSF) - End to End Data Engineering Project](https://www.youtube.com/watch?v=zfK3mJ_bkSc) (`zfK3mJ_bkSc`, **2:33:43**, published 2024-08-31) on the playlist [AWS End to End Data Engineering Projects](https://www.youtube.com/watch?v=LSlt6iVI_9Y&list=PL_Ct8Cox2p8WjETeFftZePYTvuTRDx5h-). It is **original code**, not a copy of paid/buymeacoffee sources.

Official YouTube chapters were fetched 2026-12-09 (see [notes/VIDEO.md](notes/VIDEO.md)). The recording’s producer writes three Kinesis streams (`temp_stream`, `humidity_stream`, `energy_stream`). This folder **reuses the sibling Flink schema** so both bake-off paths share one contract.

## Architecture

```mermaid
flowchart LR
  subgraph Events["Same JSONL samples"]
    CS[clickstream]
    IoT[iot]
  end

  subgraph PathA["Path 1 — MSF analogue"]
    Py[Python tumble + watermark]
  end

  subgraph PathB["Path 2 — Decodable analogue"]
    SQL["sql/*.sql on sqlite"]
  end

  subgraph Sinks["Video sinks (local JSON)"]
    PG[PostgreSQL]
    S3[S3 lake]
    Druid[Apache Druid]
    Delta[Delta Lake]
    ES[Elasticsearch]
  end

  CS --> Py
  IoT --> Py
  CS --> SQL
  IoT --> SQL
  Py --> PG
  Py --> S3
  Py --> Druid
  Py --> Delta
  Py --> ES
  SQL --> PG
  SQL --> S3
  SQL --> Druid
  SQL --> Delta
  SQL --> ES
```

Local stand-ins: `data/flink/` and `data/decodable/` (`postgres/`, `lake/`, `druid/`, `delta/`, `search/`).

## When to use which (from the recording, not a vendor page)

The video is a timed bake-off, not a feature matrix. Clock times below are the published chapters.

| You need… | The recording shows… | Use |
| --- | --- | --- |
| A pipeline in SQL, in a browser, against Kinesis | 27:00–59:00: account, IAM role, Kinesis connection, paste-a-sample schema, `UNION ALL`, `GROUP BY` avg/count, Postgres append **and** changelog connections | **Decodable** |
| Custom Java operators, `FlinkKinesisConsumer`, JDBC batch options, JAR snapshots | 59:00–2:30: new MSF project, Kinesis source, `TumblingProcessingTimeWindows` + `AggregateFunction`, JDBC sink, package, create application, submit, **then fix bugs / update snapshots / repackage / resubmit** (2:20) | **MSF** |
| The same sinks either way | Description + wrap-up: PostgreSQL, S3, Druid, Delta Lake, Elasticsearch from Kinesis | Either; wiring is the difference |
| Same-schema streams you can `UNION ALL` | Energy / humidity / temp share `{device_id, timestamp, sensor_type, value, unit}` | Decodable SQL is the shorter path in the video |
| Fine-grained job graph, parallelism, VPC, IAM on `kinesisanalytics.amazonaws.com` | MSF cluster create (2:15) and application properties | MSF |
| “I do not want a Java packaging loop” | The 2:20 resubmission chapter exists because MSF code lives in a JAR | Decodable (or this repo’s SQL files) |

Companion write-up (same author, linked from the description): Decodable is Flink + Debezium behind a SQL UI; MSF is Flink in AWS with a steeper Java/Scala setup. Append vs change streams need **two** Postgres connections on Decodable.

This repo’s Python path uses **event time + watermarks** (aligned with the sibling MSF project). The Java snippet in the recording uses **processing-time** one-minute tumbles. Treat that as a video detail, not a reason to pick a vendor.

## How to run locally

Unit tests and both paths need only Python 3.11 (3.10 works on this machine). **No Flink, no Decodable login, no keys.**

```powershell
cd C:\Users\thoma\OneDrive\Documents\data-projects\decodable-vs-managed-flink
python -m venv .venv
.\.venv\Scripts\activate
python -m pip install -r requirements-dev.txt
copy .env.example .env
python -m pytest
python -m compare both
```

That reads `data/events/*.jsonl`, drops bots / negative prices / out-of-range sensors, and writes:

- `data/flink/` — Python tumble (60s, 30s watermark)
- `data/decodable/` — SQL tumble plus hop device metrics (60s size, 30s slide)

```powershell
python -m compare flink
python -m compare sql
python -m compare.producer --count 20
```

Optional `SQL_ENGINE=duckdb` if you `pip install duckdb`; default is **sqlite** (stdlib). The `.sql` files stay sqlite-shaped (`strftime` / `datetime(..., 'unixepoch')`).

## Playlist coverage

| Chapter (YouTube, 2026-12-09) | What this repo implements |
| --- | --- |
| 00:00 Introduction / 1:45 architecture | README mermaid; Kinesis → transform → five sinks |
| 4:15 project + deps | `requirements.txt`, `.env.example`, Makefile, GHA |
| 11:06 sensor producer | `compare/producer.py` (file JSONL, same sibling schema) |
| 25:21 Kinesis streams | Terraform `enable_kinesis` **false**; two streams if flipped |
| 27:00–40:45 Decodable account + Kinesis connection + schema | `sql/00_schema.sql`, `sql/01_union.sql` (no SaaS) |
| 40:45–59:00 Decodable pipelines / aggregations | `sql/02_filter.sql`–`05_sinks.sql` + `sql_runner.py` |
| 59:00–2:06 MSF project, Kinesis source, transform, Postgres | `compare/flink_path.py` + `windows.py` |
| 2:06–2:30 package, cluster, submit, bugfix loop | Notes only; optional `enable_msf` |
| 2:30 wrap-up | Comparison table above |

## Repository layout

```
compare/     parse, windows, flink_path, sql_runner, producer
sql/         Decodable-style Flink SQL with sqlite TUMBLE/HOP stand-ins
data/events  committed JSONL (same fields as amazon-managed-flink)
terraform/   optional S3, Kinesis, MSF — all default off
notes/VIDEO.md  chapter list as fetched from YouTube
tests/       no live Flink / Decodable / AWS
```

## AWS (optional)

```powershell
cd terraform
copy terraform.tfvars.example terraform.tfvars
terraform init
terraform plan
```

With the example tfvars, plan should create **nothing**. Flip flags only if you accept the bill.

| Variable | Default | Meaning |
| --- | --- | --- |
| `enable_s3` | `false` | Lake / artifact bucket |
| `enable_kinesis` | `false` | `clickstream` + `iot` streams |
| `enable_msf` | `false` | Managed Flink application stub (also needs `enable_s3`) |

## License

MIT — see [LICENSE](LICENSE).
