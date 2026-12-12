FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go limiter.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /redis-load .

FROM scratch
COPY --from=build /redis-load /redis-load
ENTRYPOINT ["/redis-load"]
