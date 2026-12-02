.PHONY: test test-v pytest demo compile clean

PY ?= python3

test:
	$(PY) -m unittest discover -s tests -p "test_*.py"

test-v:
	$(PY) -m unittest discover -s tests -p "test_*.py" -v

pytest:
	pytest tests/ -v

demo:
	$(PY) examples/scenario_demo.py

compile:
	$(PY) -m compileall -q pointwise_delivery examples tests

clean:
	rm -rf __pycache__ pointwise_delivery/__pycache__ tests/__pycache__ examples/__pycache__ .pytest_cache
