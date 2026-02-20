FROM golang:1.22 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /bin/agent-orchestrator ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /bin/agent-orchestrator-migrate ./cmd/migrate

FROM gcr.io/distroless/base-debian12
WORKDIR /app
COPY --from=build /bin/agent-orchestrator /agent-orchestrator
COPY --from=build /bin/agent-orchestrator-migrate /agent-orchestrator-migrate
COPY openapi.yaml /app/openapi.yaml
COPY db/migrations /app/db/migrations
ENV STORE_SNAPSHOT_PATH=/tmp/store.json
EXPOSE 8000
ENTRYPOINT ["/agent-orchestrator"]
