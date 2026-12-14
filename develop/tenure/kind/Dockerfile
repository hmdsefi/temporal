# The fork's temporal-server and temporal-sql-tool with the PostgreSQL schema. Build the
# binaries for Linux first (see README.md); the build context is this directory.
FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata
COPY bin/temporal-server bin/temporal-sql-tool /usr/local/bin/
COPY schema /etc/temporal/schema
WORKDIR /etc/temporal
ENTRYPOINT ["temporal-server"]
