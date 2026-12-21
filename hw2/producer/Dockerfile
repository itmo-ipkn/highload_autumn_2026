FROM golang:1.24.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -o /producer .

FROM scratch
COPY --from=build /producer /producer
ENTRYPOINT ["/producer"]
