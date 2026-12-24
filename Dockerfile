# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27.3-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/storage-load ./cmd/storage-load
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -mod=readonly -trimpath -o /storage-load ./cmd/storage-load

FROM scratch AS loadgen
COPY --from=build /storage-load /storage-load
USER 65532:65532
ENTRYPOINT ["/storage-load"]
