# Contributing

Thanks for improving this bake-off. Keep changes small, tested, and free of secrets.

## Setup

```bash
python3.11 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
```

Copy examples, never commit the filled-in files:

```bash
cp .env.example .env
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
```

## Checks to run locally

```bash
make lint
make test
```

GitHub Actions runs the same Ruff + Pytest job on Python 3.11. Unit tests must pass without Flink, Decodable, Java, or AWS credentials. `python -m compare both` is the no-cluster path.

## Project conventions

- `compare/windows.py` is the MSF-shaped event-time tumble engine.
- `sql/*.sql` is the Decodable-shaped Flink SQL, executed by `compare/sql_runner.py` on sqlite.
- Sample events live in `data/events/` and must keep the amazon-managed-flink field lists.
- Terraform flags (`enable_s3`, `enable_kinesis`, `enable_msf`) default **false**.
- Do not commit `.env`, `terraform.tfvars`, tokens, or sink dumps.

## Pull requests

1. Branch from `main`.
2. Include tests for parse, window, SQL, or producer changes.
3. Say which path you touched (Python aggregator vs SQL files vs Terraform).
