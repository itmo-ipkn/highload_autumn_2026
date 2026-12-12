FROM golang:1.27.3-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -o /csv-generator .

FROM alpine:3.22

WORKDIR /app

COPY --from=builder /csv-generator /app/csv-generator

RUN mkdir -p /data

ENTRYPOINT ["/app/csv-generator"]