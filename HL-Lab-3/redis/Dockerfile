FROM golang:1.25.5-bookworm AS builder
WORKDIR /src
COPY app/go.mod app/go.sum ./
RUN go mod download
COPY app/ ./
RUN CGO_ENABLED=0 go build -trimpath -o /load .

FROM scratch
COPY --from=builder /load /load
ENTRYPOINT ["/load"]
