.PHONY: help test check acceptance demo bench clean

PYTHON ?= python3

help:
	@echo "make test       运行 pytest 全套（70 项）"
	@echo "make check      一键核验（pytest + acceptance + stdin 冒烟），等价 bash run_checks.sh"
	@echo "make acceptance 运行端到端验收并生成 acceptance_report.json"
	@echo "make demo       中文端到端情景演示"
	@echo "make bench      三万二千段负载矩阵 JSON"

test:
	$(PYTHON) -m pytest tests/ -q

check:
	bash run_checks.sh

acceptance:
	$(PYTHON) -m aircargo.cli acceptance --out acceptance_report.json

demo:
	$(PYTHON) -m aircargo.cli demo

bench:
	$(PYTHON) -m aircargo.cli bench

clean:
	rm -rf aircargo/__pycache__ tests/__pycache__ .pytest_cache
	rm -f solution_smoke_report.json
