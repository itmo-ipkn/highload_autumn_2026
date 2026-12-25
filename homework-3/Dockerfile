FROM --platform=$BUILDPLATFORM golang:1.23-alpine AS build
ARG TARGETARCH
WORKDIR /src
COPY go.* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOARCH=$TARGETARCH go build -o /out/ ./cmd/...

FROM apache/hadoop:3.4.3 AS hadoop
COPY hadoop/conf/ /opt/hadoop/etc/hadoop/
COPY --from=build /out/generate /out/mapreduce /usr/local/bin/
COPY hadoop/scripts/ /usr/local/bin/

FROM alpine:3.20 AS ratelimit
COPY --from=build /out/ratelimit /usr/local/bin/
USER nobody
ENTRYPOINT ["ratelimit"]
