# PostgreSQL 16 + the TimescaleDB extension (design v3.0, Review 2: Analytics' facts as a hypertable).
# Built on the SAME official Debian image as before, not timescale/timescaledb (Alpine): the data volume
# was created with glibc's en_US.utf8 collation, and a different C library could sort text differently,
# which silently corrupts text indexes. Only the `smarthire` database's analytics schema uses the extension.
FROM postgres:16

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl gnupg \
 && . /etc/os-release \
 && curl -fsSL https://packagecloud.io/timescale/timescaledb/gpgkey | gpg --dearmor -o /usr/share/keyrings/timescaledb.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/timescaledb.gpg] https://packagecloud.io/timescale/timescaledb/debian/ ${VERSION_CODENAME} main" \
      > /etc/apt/sources.list.d/timescaledb.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends "timescaledb-2-postgresql-${PG_MAJOR}" \
 && apt-get purge -y curl gnupg && apt-get autoremove -y \
 && rm -rf /var/lib/apt/lists/*
