FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY gen ./gen
COPY internal ./internal
RUN CGO_ENABLED=0 go build -o /out/server ./cmd/server && \
    CGO_ENABLED=0 go build -o /out/sink ./cmd/sink

FROM alpine:3.21
RUN adduser -D -u 10001 boosters
COPY --from=build /out/server /usr/local/bin/server
COPY --from=build /out/sink /usr/local/bin/sink
USER boosters
EXPOSE 8080
ENTRYPOINT []
