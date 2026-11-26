FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/abaxus-api . \
 && CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/abaxus-cli ./cmd/abaxus-cli

FROM alpine:3.20
# apk upgrade picks up fixed base-image packages (e.g. musl) between alpine point releases.
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates tzdata
COPY --from=builder /app/bin/abaxus-api /usr/local/bin/abaxus-api
COPY --from=builder /app/bin/abaxus-cli /usr/local/bin/abaxus-cli
EXPOSE 8080
ENTRYPOINT ["abaxus-api"]