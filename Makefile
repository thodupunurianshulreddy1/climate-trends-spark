.PHONY: install test lint run chart clean

install:
	pip install -e ".[local,dev]" matplotlib

test:
	pytest -q

lint:
	ruff check src tests scripts && ruff format --check src tests scripts

run:  ## download (first time ~440 MB) and build every layer
	python -m climate.pipeline all --export-dir exports

chart:
	python scripts/make_chart.py exports docs/france_warming.png

clean:
	rm -rf lakehouse/Tables exports spark-warehouse metastore_db
