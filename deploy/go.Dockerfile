# The Go side for the compose `app` profile: generator, dashboard, reconcile,
# rebuild-spend. Build from the repository root:
#   docker build -f deploy/go.Dockerfile -t streamcombiner-go .
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY gen gen
COPY generator generator
COPY dashboard dashboard
COPY reconcile reconcile
COPY tools tools
RUN CGO_ENABLED=0 go build -o /out/ ./generator ./dashboard ./reconcile/cmd/reconcile ./tools/rebuild-spend

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/ /usr/local/bin/
COPY generator/campaigns.yaml /etc/streamcombiner/campaigns.yaml
