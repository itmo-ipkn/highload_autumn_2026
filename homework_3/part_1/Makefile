.PONY: rm_volumes
rm_volumes:
	docker volume rm part_1_namenode_volume
	docker volume rm part_1_datanode1_volume
	docker volume rm part_1_datanode2_volume
	docker volume rm part_1_datanode3_volume

.PONY: build
build:
	docker compose build generator
