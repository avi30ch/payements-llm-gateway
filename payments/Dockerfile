FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/payments ./cmd/payments

FROM alpine:3.20
RUN apk add --no-cache ca-certificates wget
WORKDIR /app
COPY --from=build /out/payments /usr/local/bin/payments
COPY migrations ./migrations
EXPOSE 8081
USER nobody
ENTRYPOINT ["/usr/local/bin/payments"]
