#!/usr/bin/env bash
# Эксперимент с отказом DataNode. Запускается НА ХОСТЕ из папки part1-hadoop:
#   ./scripts/dn_experiment.sh stop   # остановить DN3, показать fsck/чтение/job
#   ./scripts/dn_experiment.sh start  # вернуть DN3, дождаться репликации
set -euo pipefail

# Git Bash на Windows иначе преобразует /data/... в C:/Program Files/Git/data/...
export MSYS_NO_PATHCONV=1

cd "$(dirname "$0")/.."
ACTION="${1:-stop}"
FILE="/data/events/events.csv"
NE="docker exec hadoop-namenode"

fsck_summary() { $NE hdfs fsck "$FILE" 2>&1 | grep -E "Under-replicated|HEALTHY|missing|Missing|Default replication|Average block" || true; }

case "$ACTION" in
  stop)
    echo "===== BEFORE STOP: fsck (ожидаем HEALTHY) ====="
    fsck_summary

    echo
    echo "===== STOPPING datanode3 ====="
    docker compose stop datanode3

    echo
    echo "===== Waiting 75s for NameNode to declare DN dead ====="
    sleep 75

    echo "===== fsck AFTER STOP (ожидаем under-replicated) ====="
    $NE hdfs fsck "$FILE" -files -blocks -locations 2>&1 | head -20

    echo
    echo "===== dfsadmin report ====="
    $NE bash -c 'hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|Dead datanodes|Under-replicated"' || true

    echo
    echo "===== READ TEST: полное чтение файла при потере DN ====="
    $NE bash -c "time hdfs dfs -cat $FILE 2>/dev/null | wc -l"

    echo
    echo "===== MR JOB TEST при деградации ====="
    OUT="/jobs/out/dn-fail-test-$(date +%s)"
    $NE bash -c "hdfs dfs -rm -r -f $OUT 2>/dev/null || true"
    $NE bash -c "yarn jar /opt/jobs/events-mr-job.jar -Djob.enable.combiner=true $FILE $OUT" 2>&1 | grep -E "map 100|Job .* completed|BAD_RECORDS|Map output records|Reduce input records" | head -10 || echo "JOB FAILED"
    echo "Результат задачи:"
    $NE bash -c "hdfs dfs -cat $(echo $OUT)/part-* 2>/dev/null" || true
    echo "STOP_EXPERIMENT_DONE"
    ;;

  start)
    echo "===== STARTING datanode3 ====="
    docker compose start datanode3
    sleep 20

    echo
    echo "===== Ждём восстановления репликации (до 8 минут) ====="
    for i in $(seq 1 24); do
      STATUS=$($NE hdfs fsck "$FILE" 2>&1 | grep -E "Under-replicated blocks|The filesystem under path" | tr '\n' ' ')
      echo "[$i] $STATUS"
      if echo "$STATUS" | grep -q "Under-replicated blocks:.\?0 (0.0 %)" && echo "$STATUS" | grep -q HEALTHY; then
        echo "===== РЕПЛИКАЦИЯ ВОССТАНОВЛЕНА ====="
        break
      fi
      sleep 20
    done

    echo
    echo "===== fsck AFTER RESTORE (ожидаем HEALTHY, Live_repl=3) ====="
    $NE hdfs fsck "$FILE" -files -blocks -locations 2>&1 | head -16
    $NE hdfs fsck "$FILE" 2>&1 | tail -3
    echo "START_EXPERIMENT_DONE"
    ;;

  *) echo "usage: $0 <stop|start>"; exit 1 ;;
esac
