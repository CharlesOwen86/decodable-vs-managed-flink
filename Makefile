PYTHON ?= python

.PHONY: help install test lint fmt run run-flink run-sql produce

help:
	@echo "install    pip install requirements-dev.txt"
	@echo "test       pytest (no Flink / Decodable / AWS)"
	@echo "lint       ruff check"
	@echo "fmt        ruff format"
	@echo "run        both local paths"
	@echo "run-flink  Python aggregator (MSF analogue)"
	@echo "run-sql    Decodable-style SQL on sqlite"
	@echo "produce    write generated JSONL into data/events"

install:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements-dev.txt

test:
	$(PYTHON) -m pytest

lint:
	$(PYTHON) -m ruff check .

fmt:
	$(PYTHON) -m ruff format .

run:
	$(PYTHON) -m compare both

run-flink:
	$(PYTHON) -m compare flink

run-sql:
	$(PYTHON) -m compare sql

produce:
	$(PYTHON) -m compare.producer
