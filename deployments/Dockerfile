FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/rate-limiter ./cmd/rate-limiter

FROM alpine:3.21
RUN adduser -D app
USER app
COPY --from=build /out/rate-limiter /usr/local/bin/rate-limiter
EXPOSE 9090 9091
ENTRYPOINT ["rate-limiter"]
