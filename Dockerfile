# syntax=docker/dockerfile:1
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/cerberusd ./cmd/cerberusd \
 && CGO_ENABLED=0 go build -trimpath -o /out/cerberusctl ./cmd/cerberusctl

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/cerberusd /out/cerberusctl /usr/local/bin/
VOLUME /data
ENTRYPOINT ["/usr/local/bin/cerberusd"]
