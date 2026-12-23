FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY gen ./gen
COPY internal ./internal
RUN CGO_ENABLED=0 go build -o /out/server ./cmd/server

FROM alpine:3.21
RUN adduser -D -u 10001 boosters
COPY --from=build /out/server /usr/local/bin/server
USER boosters
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/server"]
