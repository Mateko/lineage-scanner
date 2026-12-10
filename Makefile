.PHONY: install lint format typecheck test check demo clean

install:
	uv sync --all-extras

lint:
	uv run ruff check src tests
	uv run ruff format --check src tests

format:
	uv run ruff check --fix src tests
	uv run ruff format src tests

typecheck:
	uv run mypy

test:
	uv run pytest --cov --cov-report=term-missing

check: lint typecheck test

demo:
	uv run lineage-scan scan tests/fixtures/sample_repo -f html -f json -f mermaid -f openlineage -o lineage-report

clean:
	rm -rf lineage-report .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov dist build
