# Redis (rate limiter)

## Max memory policy

In this app `volatile-lru` is used because:
 - `volatile`: in this app all keys have TTL.
 - `lru`: this app is a rate limiter and "least recently used" keys are less important.

## How to run

Build and run main containers
```
docker compose build
docker compose up -d
```

Build one-off container
```
docker compose build load_test
```

Run the load_test script three times:
- twice in the first 60 seconds
- once after 60 seconds
```
docker compose --profile test run --rm load_test
```

Notes:
- In the first run 100 requests will be successful and the rest will get error 429.
- In the second run all requests will get error 429.
- In the third run 100 requests will be successful again.

![Screenshot-1-1](./assets/1-1.png)

