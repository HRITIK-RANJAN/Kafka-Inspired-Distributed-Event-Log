# Every binary of the project in one small image. Build: docker build -t kafkalog .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.20
RUN adduser -D -u 10001 kafkalog && mkdir -p /data /app && chown kafkalog /data
COPY --from=build /out/ /usr/local/bin/
COPY configs /app/configs
WORKDIR /app
USER kafkalog
VOLUME /data
EXPOSE 7901 7902 7903 7911
# Default: show the tools. docker-compose.yml overrides the command per service.
CMD ["klctl"]
