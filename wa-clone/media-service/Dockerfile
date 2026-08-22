FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o media-service .

FROM alpine:latest
WORKDIR /app
RUN mkdir -p uploads
COPY --from=builder /app/media-service .
EXPOSE 8083
CMD ["./media-service"]
