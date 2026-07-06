.DEFAULT_GOAL := help
SHELL := /bin/bash

RUST_DIR := runtime-rust
PY_DIR := workers-python

.PHONY: help setup build test lint fmt run-rust run-worker docker-up docker-down clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

setup: ## Install toolchains and dependencies
	./scripts/setup.sh

build: ## Build the Rust runtime (release)
	cd $(RUST_DIR) && cargo build --release --locked

test: ## Run all tests (Rust + Python)
	cd $(RUST_DIR) && cargo test --locked
	cd $(PY_DIR) && python -m pytest

lint: ## Lint and type-check both stacks
	cd $(RUST_DIR) && cargo fmt --check && cargo clippy --all-targets -- -D warnings
	cd $(PY_DIR) && python -m ruff check . && python -m ruff format --check . && python -m mypy axon_worker

fmt: ## Auto-format both stacks
	cd $(RUST_DIR) && cargo fmt
	cd $(PY_DIR) && python -m ruff check --fix . && python -m ruff format .

run-rust: ## Run the gateway locally
	./scripts/run-rust.sh

run-worker: ## Run a Python worker locally
	./scripts/run-worker.sh

docker-up: ## Start the full stack with Docker Compose
	./scripts/dev-up.sh

docker-down: ## Stop the stack
	./scripts/dev-down.sh

clean: ## Remove build artifacts
	./scripts/clean.sh
