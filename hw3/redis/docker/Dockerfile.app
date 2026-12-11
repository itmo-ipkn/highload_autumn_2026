FROM golang:1.26-alpine AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY ./cmd/app ./cmd/app
COPY ./internal ./internal/
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/app

FROM alpine:3.19
RUN apk add --no-cache ca-certificates curl tzdata

WORKDIR /app
COPY --from=builder /out/app /app/app

ENTRYPOINT ["./app"]
