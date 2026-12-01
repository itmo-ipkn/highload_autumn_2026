# bigdata-lab

ДЗ №3 по курсу «Высоконагруженные системы». Сейчас подготовлены HDFS и автоматическая загрузка событий.

## Запуск

Нужны Docker и Docker Compose. Из корня репозитория:

```sh
cd bigdata-lab
docker-compose up -d --build
docker-compose logs -f hdfs-init
```

Условие завершения загрузки: `hdfs-init` завершился с кодом `0`. После этого просмотр логов можно закрыть через `Ctrl+C`.

```sh
docker-compose ps -a
docker-compose exec namenode hdfs fsck /input/events.csv -files -blocks -locations
```

Ожидаются статус `HEALTHY`, восемь блоков и `Live_repl=3` у каждого блока.
Веб-интерфейс NameNode: http://localhost:9870.

## Данные

Kotlin-генератор создаёт CSV без заголовка размером около 250 МиБ. Порядок полей: `event_id,user_id,type,produced_at,amount`.
Типы событий: `purchase`, `refund`, `transfer`. Каждая тысячная строка содержит только два поля и предназначена для проверки Counter битых строк в MapReduce.
Seed задаётся через переменную окружения `GENERATOR_SEED`, по умолчанию `100`.

Выбран блок 32 МиБ: файл разбивается на восемь блоков, их расположение удобно проверить через `fsck`. Для каждого блока задано три копии.
`hdfs-init` дожидается готовности HDFS, генерирует и загружает `/input/events.csv`, затем ожидает появления трёх копий каждого блока. При повторном запуске существующий файл сохраняется.

Остановка с сохранением томов:

```sh
docker-compose stop
```

## Размещение блоков

Скриншот после команды `docker-compose exec namenode hdfs fsck /input/events.csv -files -blocks -locations`.

![Блоки и расположение реплик events.csv](hdfs-blocks.png)

## MapReduce

После сборки образа командой `docker-compose up -d --build` из `bigdata-lab`:

```sh
./mapreduce /input/events.csv /output/events
docker-compose exec namenode hdfs dfs -cat /output/events/part-r-00000
```

Каталог результата должен отсутствовать перед запуском. Для повторного прогона укажите другой выходной путь.

Java-задача считает количество событий и сумму `amount` по типам. Формат результата: `type`, количество, сумма, разделённые табуляцией.
Суммы складываются через `BigDecimal`. Строки с неверным числом полей, пустыми полями или некорректной суммой пропускаются и учитываются в пользовательском Counter `BAD_ROWS`.

Вычисления выполняются в local-режиме MapReduce внутри клиентского контейнера, вход и результат хранятся в HDFS. Для запуска используется образ init-сервиса с другой командой. Загрузка данных при этом не вызывается.
