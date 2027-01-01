# Imagem creditpulse/flink (fase 3). Construída a partir da raiz do
# repositório (`make flink-build`, que chama `docker compose build jobmanager`), porque o jar leva
# os contratos de contracts/ e o build pode precisar da CA local de docker/ca-extra/.
#
# Estágio 1: compila o jar com o Maven, sem JDK na máquina do desenvolvedor.
FROM maven:3.9-eclipse-temurin-17 AS build

# Máquinas atrás de inspeção TLS põem a CA pública em docker/ca-extra/*.crt (ignorada pelo Git).
COPY docker/ca-extra/ /tmp/ca-extra/
RUN for c in /tmp/ca-extra/*.crt; do \
        [ -f "$c" ] && keytool -importcert -noprompt -cacerts -storepass changeit \
            -alias "$(basename "$c")" -file "$c"; \
    done; rm -rf /tmp/ca-extra; true

WORKDIR /src/flink
COPY flink/pom.xml ./pom.xml
RUN mvn -B -q dependency:go-offline -DexcludeReactor=false || true
COPY contracts/ /src/contracts/
COPY flink/src ./src
COPY flink/sql ./sql
COPY flink/config ./config
RUN mvn -B -DskipTests package \
    && mvn -B -q dependency:copy-dependencies -DoutputDirectory=/src/extra \
        -DincludeArtifactIds=log4j-layout-template-json,postgresql \
    && [ "$(ls /src/extra | wc -l)" = 2 ]

# Estágio 2: a imagem oficial do Flink com o jar, o driver do Postgres, o plugin do ABFS e o log JSON.
FROM flink:1.20.2-scala_2.12-java17

COPY --from=build /src/flink/target/creditpulse-flink.jar /opt/flink/usrlib/creditpulse-flink.jar
# O driver do Postgres fica no carregador do Flink, e não no jar: registrado uma vez só, não segura as
# classes dos jobs encerrados.
COPY --from=build /src/extra/ /opt/flink/lib/
# A thread de limpeza do driver vive 30 s sem conexões e segura as classes do job que a criou. Com 1 s, ela
# termina entre parar e religar os jobs. As opções vão por variável: no `FLINK_PROPERTIES`, o
# `docker-entrypoint` tira os espaços e duas opções chegam à JVM coladas numa só.
ENV FLINK_ENV_JAVA_OPTS_TM="-Duser.timezone=UTC -Dpgjdbc.config.cleanup.thread.ttl=1000"
RUN mkdir -p /opt/flink/plugins/azure-fs-hadoop \
    && cp /opt/flink/opt/flink-azure-fs-hadoop-1.20.2.jar /opt/flink/plugins/azure-fs-hadoop/ \
    && mkdir -p /opt/flink/checkpoints /opt/flink/creditpulse \
    && chown -R flink:flink /opt/flink/checkpoints /opt/flink/creditpulse /opt/flink/usrlib
COPY flink/src/main/resources/log4j2.properties /opt/flink/conf/log4j-console.properties
COPY flink/sql/ /opt/flink/creditpulse/sql/
COPY flink/config/ /opt/flink/creditpulse/config/
