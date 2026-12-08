.PHONY: up status down fsck read with without compare counters stop-datanode start-datanode failure recover logs

up:
	docker compose up -d --build
	docker compose wait init

status:
	docker compose ps
	docker compose exec -T namenode hdfs dfsadmin -report

down:
	docker compose down

fsck:
	docker compose exec -T namenode hdfs fsck /lab/input/events.csv -files -blocks -locations

read:
	docker compose exec -T client bash -lc 'hdfs dfs -cat /lab/input/events.csv > /dev/null && echo "Full file read succeeded"'

# Один запуск Streaming; without отключает combiner.
with without failure:
	docker compose exec -T client bash -o pipefail -c '\
		hdfs dfs -mkdir -p /lab/output; \
		hdfs dfs -rm -r -f /lab/output/$@; \
		mapred streaming \
		  -D mapreduce.job.name=hw3-events-$@ \
		  -files /opt/lab/dist/mapper.js,/opt/lab/dist/aggregate.js \
		  -input /lab/input/events.csv -output /lab/output/$@ \
		  -mapper "node mapper.js" -reducer "node aggregate.js --final" \
		  $(if $(filter without,$@),,-combiner "node aggregate.js") \
		  -numReduceTasks 1 2>&1 | tee /tmp/lab-data/$@.log \
		  && hdfs dfs -cat "/lab/output/$@/part-*"'


compare:
	docker compose exec -T client bash -e -o pipefail -c 'diff -u <(hdfs dfs -cat "/lab/output/with/part-*" | sort) <(hdfs dfs -cat "/lab/output/without/part-*" | sort) && echo "Aggregates match"' 

counters:
	docker compose exec -T client bash -lc 'for mode in with without; do echo "$$mode:"; grep -E "Map output records|Reduce input records|Skipped=" /tmp/lab-data/$$mode.log; done'

stop-datanode:
	docker compose stop datanode-3

start-datanode:
	docker compose start datanode-3

recover:
	docker compose start datanode-3
	docker compose exec -T namenode hdfs fsck /lab/input/events.csv -files -blocks -locations

logs:
	docker compose exec -T client bash -lc 'ls -lh /tmp/lab-data/*.log'
