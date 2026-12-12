.PHONY: build check test scenarios lint e2e lin stress stress-faults demos
LIN_SECONDS ?= 30
PYTHON ?= python3
build:
	chmod +x bin/zkcli bin/zkserver
	$(PYTHON) -m compileall -q zkcoord
lint:
	$(PYTHON) -m compileall -q zkcoord tests
check: lint test
test:
	$(PYTHON) -B tests/run_suite.py
scenarios:
	$(PYTHON) -B tests/run_suite.py --scenarios
e2e:
	PYTHONPATH=tests $(PYTHON) -B -m unittest -v scenarios.test_e2e test_integration
lin:
	LIN_SECONDS=$(LIN_SECONDS) PYTHONPATH=tests $(PYTHON) -B -m unittest -v scenarios.test_history test_linear
demos: build
	@set -e; work=$$(mktemp -d); export ZK_DIR="$$work/cluster" DEMO_AUTO=1; \
	for demo in scripts/demo-*.sh; do bash "$$demo"; done; \
	bin/zkcli cluster -dir "$$ZK_DIR" wipe; rmdir "$$work"
stress-faults:
	@for i in $$(seq 1 $${RUNS:-50}); do \
		PYTHONPATH=tests $(PYTHON) -B -m unittest -v \
			scenarios.test_raft_network.NetworkCases.test_Figure8Unreliable \
			scenarios.test_raft_network.NetworkCases.test_Churn || exit 1; \
	done
stress:
	@for i in $$(seq 1 $${RUNS:-10}); do \
		PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest discover -s tests -p test_raft.py || exit 1; \
	done
