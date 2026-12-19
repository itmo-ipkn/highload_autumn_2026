.PHONY: hadoop-up hadoop-mini hadoop-experiment hadoop-down
hadoop-up:
	COMPOSE_REMOVE_ORPHANS=0 docker compose -f compose.hadoop.yaml up -d --build
	sh scripts/wait-hadoop-init.sh -f compose.hadoop.yaml
hadoop-mini:
	bash scripts/hadoop-experiment.sh mini
hadoop-experiment:
	bash scripts/hadoop-experiment.sh full
hadoop-down:
	COMPOSE_REMOVE_ORPHANS=0 docker compose -f compose.hadoop.yaml down
