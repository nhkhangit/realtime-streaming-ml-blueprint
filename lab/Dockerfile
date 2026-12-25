FROM golang:1.25-bookworm AS object-store
ENV CGO_ENABLED=0
ARG MINIO_VERSION=v0.0.0-20260212201848-7aac2a2c5b7c
RUN go mod download github.com/minio/minio@${MINIO_VERSION} && \
    cd /go/pkg/mod/github.com/minio/minio@${MINIO_VERSION} && go build -o /minio .

FROM maven:3.9.11-eclipse-temurin-17
RUN apt-get update && apt-get install -y --no-install-recommends python3 ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
ARG CLICKHOUSE=clickhouse-common-static-25.8.3.66-amd64
RUN curl -fsSL --retry 4 "https://packages.clickhouse.com/tgz/stable/${CLICKHOUSE}.tgz" -o /tmp/ch.tgz && \
    echo '157ebcceb1c4228fdc17d64960035a62b311c1995338c8b70014ec6efdb4947b24214daa6b60759e8ec446758522b560ecb9612fb0921473366bc9f8673ce577  /tmp/ch.tgz' | sha512sum -c - && \
    tar -xzf /tmp/ch.tgz -C /usr/local/bin --strip-components=3 "clickhouse-common-static-25.8.3.66/usr/bin/clickhouse" && rm /tmp/ch.tgz
COPY --from=object-store /minio /usr/local/bin/minio
WORKDIR /lab
COPY stream/pom.xml stream/pom.xml
COPY batch/pom.xml batch/pom.xml
RUN mvn -B -ntp -f stream/pom.xml dependency:build-classpath -Dmdep.outputFile=target/classpath && \
    mvn -B -ntp -f batch/pom.xml dependency:build-classpath -Dmdep.outputFile=target/classpath
COPY stream/src stream/src
COPY batch/src batch/src
RUN mvn -B -ntp -f stream/pom.xml compile && mvn -B -ntp -f batch/pom.xml compile
COPY *.py ./
ENV PYTHONDONTWRITEBYTECODE=1
ENTRYPOINT ["python3", "-u", "replay.py", "--minio", "--clickhouse", "--broker", "broker:9092"]
