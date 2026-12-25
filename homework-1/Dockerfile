FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /bin/ ./cmd/...

FROM alpine:3.20
COPY --from=build /bin/app /usr/local/bin/
USER nobody
CMD ["app"]
