.DEFAULT_GOAL := help

.PHONY: help up build ping config single multi ttl down reset

help:
	@echo "make up      — запустить Redis"
	@echo "make build   — собрать образ скрипта нагрузки"
	@echo "make ping    — проверить доступность Redis"
	@echo "make config  — показать настройки Redis"
	@echo "make single  — 30 секунд, 200 обращений/с, один пользователь"
	@echo "make multi   — 30 секунд, 200 обращений/с, десять пользователей"
	@echo "make ttl     — нагрузка и проверка восстановления после TTL"
	@echo "make down    — остановить стенд, сохранив данные"
	@echo "make reset   — остановить стенд и УДАЛИТЬ данные"

up:
	docker compose up -d

build:
	docker compose --profile tools build load

ping:
	docker compose exec redis redis-cli ping

config:
	docker compose exec redis redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy

single:
	docker compose run --rm load 30 200 1

multi:
	docker compose run --rm load 30 200 10

ttl:
	docker compose run --rm load 30 200 1 ttl

down:
	docker compose down

reset:
	docker compose down -v
