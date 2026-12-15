FROM golang:1.27-alpine AS build
ARG CMD
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/app ./cmd/${CMD}

FROM gcr.io/distroless/static-debian12:nonroot
# Static busybox under the name wget: distroless has no shell or HTTP client for healthchecks.
COPY --from=busybox:1.37.0-musl /bin/busybox /bin/wget
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]
