FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY kv ./kv
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -o /server ./cmd/server

FROM alpine:3.20
COPY --from=build /server /server
EXPOSE 8080
ENTRYPOINT ["/server"]
