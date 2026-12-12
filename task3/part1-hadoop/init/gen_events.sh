#!/usr/bin/env bash
# Генерирует events.csv (~260 МБ) в /data/shared внутри контейнера.
# Формат: event_id,user_id,type,produced_at,amount
set -euo pipefail

ROWS="${ROWS:-5000000}"
OUT="${OUT:-/data/shared/events.csv}"
TYPES=(view click add_to_cart purchase refund)
# Неравномерные веса: 45/20/15/15/5
WEIGHTS=(4500 2000 1500 1500 500)

mkdir -p "$(dirname "$OUT")"
# маркер готовности: снимаем в начале, ставим в конце (чтобы hdfs-init
# не подхватил старый маркер от предыдущего запуска)
rm -f /data/shared/datagen.done
# перезаписываем файл при повторном запуске
: > "$OUT"
echo "event_id,user_id,type,produced_at,amount" > "$OUT"

# Используем bash с целочисленной арифметикой: быстро и без внешних зависимостей.
BASE_TS=$(( $(date -d '2026-09-01' +%s) ))

awk -v rows="$ROWS" -v base_ts="$BASE_TS" '
BEGIN {
  srand(20261212);
  split("view click add_to_cart purchase refund", T, " ");
  # кумулятивные веса из 10000
  c1 = 4500; c2 = 8500; c3 = 10000; c4 = 11500; c5 = 12000;
  for (i = 1; i <= rows; i++) {
    # ~0.1% битых строк: неверное число полей / нечисловой amount / пустой тип
    if (i % 997 == 0) {
      kind = int(rand() * 3);
      if (kind == 0)       printf "evt-%09d,broken_row_with_too_few_fields\n", i;
      else if (kind == 1)  printf "evt-%09d,%d,click,2026-10-01T00:00:00Z,NaN_amount\n", i, int(rand() * 100000) + 1;
      else                 printf "evt-%09d,%d,,2026-10-01T00:00:00Z,12.34\n", i, int(rand() * 100000) + 1;
      continue;
    }
    r = rand() * 12000;
    if      (r < c1) t = T[1];
    else if (r < c2) t = T[2];
    else if (r < c3) t = T[3];
    else if (r < c4) t = T[4];
    else             t = T[5];
    uid = int(rand() * 100000) + 1;
    ts = base_ts + int(rand() * 7776000);  # 90 дней
    # логнормально-подобное распределение суммы: медиана ~100, тяжёлый хвост
    u = rand(); if (u == 0) u = 0.000001;
    ln = -0.6 + 1.1 * (rand() + rand() + rand() + rand() - 2) * 2.449;  # ~N(0,1) через IRWS-подобную сумму
    amount = 100 * exp(ln);
    if (t == "view" || t == "click") amount = 0;
    printf "evt-%09d,%d,%s,%s,%.2f\n", i, uid, t, strftime("%Y-%m-%dT%H:%M:%SZ", ts), amount;
  }
}' >> "$OUT"

touch /data/shared/datagen.done
ls -la "$OUT"
echo "DATAGEN_DONE"
