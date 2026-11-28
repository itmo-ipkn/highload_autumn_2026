FROM golang:1.24.5-alpine AS build
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go dlt.go sequence.go ./
RUN CGO_ENABLED=1 go build -o /verify .

FROM alpine:3.22
COPY --from=build /verify /verify
ENTRYPOINT ["/verify"]
