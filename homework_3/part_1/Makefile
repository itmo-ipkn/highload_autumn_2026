.PONY: cp_env
cp_env:
	cp .env.example .env

.PONY: rm_volumes
rm_volumes:
	docker volume rm part_1_namenode_volume
	docker volume rm part_1_datanode1_volume
	docker volume rm part_1_datanode2_volume
	docker volume rm part_1_datanode3_volume

.PONY: build
build:
	docker compose build generator

.PONY: run_mapred
run_mapred:
	docker compose exec resourcemanager bash yarn jar \
			/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
			-D mapreduce.job.reduces=3 \
			-files /tmp/mapred/mapper.py,/tmp/mapred/reducer.py \
			-input /data/output.csv \
			-output /data/results/ \
			-mapper 'python3 mapper.py' \
			-reducer 'python3 reducer.py'

.PONY: run_mapred_combiner
run_mapred_combiner:
	docker compose exec resourcemanager bash yarn jar \
			/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
			-D mapreduce.job.reduces=3 \
			-files /tmp/mapred/mapper.py,/tmp/mapred/reducer.py \
			-input /data/output.csv \
			-output /data/results_combiner/ \
			-mapper 'python3 mapper.py' \
			-combiner 'python3 reducer.py' \
			-reducer 'python3 reducer.py'

.PONY: check_file
check_file:
	docker compose exec namenode bash hdfs fsck /data/output.csv -files -blocks -locations

.PONY: rm_outdated_results
rm_outdated_results:
	docker compose exec namenode bash hdfs dfs -rm -f -r /data/results
	docker compose exec namenode bash hdfs dfs -rm -f -r /data/results_combiner

.PONY: cat_results
cat_results:
	docker compose exec namenode bash hdfs dfs -cat /data/results/part-00000 /data/results/part-00001 /data/results/part-00002

.PONY: cat_results_with_combiner
cat_results_with_combiner:
	docker compose exec namenode bash hdfs dfs -cat /data/results_combiner/part-00000 /data/results_combiner/part-00001 /data/results_combiner/part-00002
