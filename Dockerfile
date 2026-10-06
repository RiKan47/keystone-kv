FROM golang:1.27.1-alpine@sha256:8a5910f31396cd4d89662f56c68b3ae31d374308270a1c3bd96672ee5ed43414 AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /out/keystone ./cmd/keystone
RUN mkdir -p /out/data

FROM scratch
COPY --from=build /out/keystone /keystone
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
EXPOSE 6380
ENTRYPOINT ["/keystone"]
CMD ["-addr", "0.0.0.0:6380"]
