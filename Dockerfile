FROM golang:1.22 as build
WORKDIR /app
COPY . .
RUN go build -o /out/raftkv-node ./cmd/node
RUN go build -o /out/raftkv-client ./cmd/client

FROM gcr.io/distroless/base-debian12
WORKDIR /
COPY --from=build /out/raftkv-node /raftkv-node
COPY --from=build /out/raftkv-client /raftkv-client
ENTRYPOINT ["/raftkv-node"]
