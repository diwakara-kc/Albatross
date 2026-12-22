# Build:
#   podman build -t quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0 -f deploy/Dockerfile .
#   podman push quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/albatross-agent ./cmd/albatross-agent

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=build /out/albatross-agent /albatross-agent
USER nonroot:nonroot
ENTRYPOINT ["/albatross-agent"]