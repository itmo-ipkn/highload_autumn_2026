# Часть 2. ClickHouse

## Запуск

```bash
docker compose up -d --build
```

### Число событий по event_type и toStartOfHour(event_time)

![img_2.png](img_2.png)

### Топ-10 пользователей по сумме amount среди purchase

![img_1.png](img_1.png)


### Quantiles(0.5, 0.9, 0.99)(amount) по странам

![img_3.png](img_3.png)