FROM golang:1.27.4-alpine AS generator

WORKDIR /src
COPY generator/ ./
RUN CGO_ENABLED=0 go build -o /generate-events .

FROM apache/hadoop:3.4.2

COPY --from=generator /generate-events /usr/local/bin/generate-events
