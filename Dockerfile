FROM quay.io/quarkus/ubi10-quarkus-mandrel-builder-image:jdk-25 AS builder

USER root
WORKDIR /project
COPY . .

RUN sed -i 's/\r$//' ./gradlew \
    && chown -R 1001:0 /project \
    && chmod +x ./gradlew

RUN chown -R 1001:0 /project && chmod +x ./gradlew

USER 1001
RUN ./gradlew build --no-daemon \
    -Dquarkus.native.enabled=true \
    -Dquarkus.package.jar.enabled=false \
    -x test

FROM registry.access.redhat.com/ubi10/ubi-minimal:latest

WORKDIR /work/
RUN mkdir -p /work/logs \
    && chown -R 1001:root /work \
    && chmod -R "g+rwX" /work

COPY --chown=1001:root --from=builder /project/build/*-runner /work/application
RUN chmod +x /work/application

EXPOSE 8083
USER 1001

ENTRYPOINT ["./application", "-Dquarkus.http.host=0.0.0.0"]