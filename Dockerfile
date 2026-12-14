FROM golang:1.27.4-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" \
    -o /out/nexus ./cmd/api


FROM alpine:3.22

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S nexus \
    && adduser -S -G nexus nexus

WORKDIR /app

COPY --from=builder /out/nexus /app/nexus

USER nexus:nexus

EXPOSE 8080 9091

ENTRYPOINT ["/app/nexus"]