# syntax=docker/dockerfile:1.7
FROM golang:1.26-alpine AS build
WORKDIR /src
RUN apk add --no-cache ca-certificates
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w \
    -X github.com/fetachino/atlasstream/internal/version.Version=${VERSION} \
    -X github.com/fetachino/atlasstream/internal/version.Commit=${COMMIT} \
    -X github.com/fetachino/atlasstream/internal/version.BuildDate=${BUILD_DATE}" \
    -o /out/atlasstream ./cmd/atlasstream

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/atlasstream /usr/local/bin/atlasstream
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/atlasstream"]
