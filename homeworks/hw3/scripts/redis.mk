.PHONY: redis-experiment redis-integration
redis-experiment:
	python3 scripts/redis-experiment.py

redis-integration:
	sh scripts/redis-integration.sh
