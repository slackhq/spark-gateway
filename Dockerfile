FROM node:24-alpine AS ui

WORKDIR /src/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN mkdir -p ../internal/gateway/ui/dist && npm run build

FROM golang:1.26.10 AS build

ENV GOOS=linux \
    GOARCH=amd64 \
    CGO_ENABLED=0

COPY . /src
COPY --from=ui /src/internal/gateway/ui/dist /src/internal/gateway/ui/dist

WORKDIR /src/

# build gateway
RUN go generate ./cmd/gateway/
RUN go build -o /gateway ./cmd/gateway/

# build sparkManager
RUN go generate ./cmd/sparkManager/
RUN go build -o /sparkManager ./cmd/sparkManager/

# build tests
RUN go build -o /tests ./cmd/tests/

FROM alpine:3.22 AS runner

# tini for proper signal handling/zombie reaping; ca-certificates for TLS.
# eMudhra 53119: fail the build unless ca-certificates is >= 20261020-r0.
RUN apk add --no-cache --upgrade tini ca-certificates ca-certificates-bundle && \
    for p in ca-certificates ca-certificates-bundle; do \
      v="$(apk info -e -v "$p" | sed "s/^$p-//")"; \
      case "$(apk version -t "${v:-0}" 20261020-r0)" in "="|">") ;; *) \
        echo "$p (${v:-not installed}) is older than 20261020-r0" >&2; exit 1;; esac; \
    done \
    && addgroup -S spark && adduser -S -G spark spark

COPY --from=build /gateway /gateway
COPY --from=build /sparkManager /sparkManager
COPY --from=build /tests /tests

USER spark

ENTRYPOINT ["/sbin/tini", "--"]
CMD ["/gateway"]
