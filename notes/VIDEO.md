# Video outline — Decodable vs AWS MSF

Fetched from YouTube 2026-12-09 (America/New_York).

- Title: Decodable vs AWS Managed Service for Apache Flink (MSF) - End to End Data Engineering Project
- Channel: CodeWithYu
- Id: `zfK3mJ_bkSc`
- URL: https://www.youtube.com/watch?v=zfK3mJ_bkSc
- Published: 2024-08-31
- Duration: 2:33:43

## Official timestamps

| Time | Chapter |
| --- | --- |
| 00:00 | Introduction |
| 1:45 | Systems architecture |
| 4:15 | Setting up a new Project and Installing Dependencies |
| 11:06 | Coding the Sensor Data Producer |
| 25:21 | Setting up Kinesis Streams |
| 27:00 | Setting up your Decodable Account |
| 29:00 | Setting up Connection to AWS Kinesis from Decodable |
| 35:40 | Connecting to Kinesis Streaming Sources from Decodable |
| 40:45 | Creating Pipelines on Decodable |
| 44:48 | Creating Transformation and Aggregation Pipelines on Decodable |
| 59:00 | AWS Managed Service for Apache Flink (MSF) |
| 1:00:30 | Setting up a new Apache Flink MSF Project |
| 1:19:31 | Connecting to Kinesis Streams from Apache Flink |
| 1:36:28 | Transforming Kinesis Stream Data with Apache Flink |
| 1:37:35 | Writing Data to Postgres Sink with Apache Flink |
| 2:06:15 | Packaging Flink Code for AWS MSF |
| 2:15:00 | Creating AWS Managed Service for Apache Flink Cluster |
| 2:17:00 | Submitting Flink Job to MSF Cluster |
| 2:20:00 | Fixing Bugs, Updating Code Snapshots, Repackaging and Resubmission |
| 2:30:10 | Wrapping up |
| 2:31:21 | Documentation, Resources and Getting help |
| 2:33:00 | Outro |

## Description (abridged)

Ease of use: Decodable vs Amazon Managed Service for Apache Flink. Both read **Kinesis Streams**, transform/aggregate, sink to **PostgreSQL, S3, Apache Druid, Delta Lake, and Elasticsearch**. Decodable is the UI/SQL path; MSF is the heavier AWS Flink setup.

Paid full Flink source is on buymeacoffee; this repo does not copy it.

Companion article (same author, linked from the description): Decodable runs Flink + Debezium; SQL dialect is Flink SQL; Postgres needs separate append vs changelog connections.
