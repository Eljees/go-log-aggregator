FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/aggregator ./cmd/aggregator

FROM alpine:3.21
RUN adduser -D -u 10001 appuser
COPY --from=builder /out/aggregator /usr/local/bin/aggregator
USER appuser
EXPOSE 8080 9000
ENTRYPOINT ["aggregator"]
