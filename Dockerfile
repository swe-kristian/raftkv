FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/raftkv ./cmd/raftkv

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/raftkv /raftkv
EXPOSE 6379 7000
ENTRYPOINT ["/raftkv"]
