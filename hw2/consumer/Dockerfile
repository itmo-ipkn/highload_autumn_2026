FROM golang:1.24.5-alpine AS build
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go sink.go ./
RUN CGO_ENABLED=1 go build -o /consumer .

FROM alpine:3.22
RUN apk add --no-cache sqlite
COPY --from=build /consumer /consumer
ENTRYPOINT ["/consumer"]
