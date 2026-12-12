# Часть 3. Redis

## Развёртывание

```bash
cd redis
docker compose up -d
pip install redis     # нужен для нагрузочного теста
```

## Нагрузочный тест


Тест многопоточный (32 воркера), каждый пользователь получает ровно 100
разрешённых запросов, остальные отклоняются


#### 7 500 операций
```bash
python3 rate_limiter.py 50 150 32
```
![тест 7 500](images/01_test_7500.png)

#### 20 000 операций
```bash
python3 rate_limiter.py 100 200 32 
```
![тест 20 000](images/02_test_20000.png)


#### 200 000 операций
```bash
python3 rate_limiter.py 200 1000 32 
```
![тест 200 000](images/03_test_200000.png)



