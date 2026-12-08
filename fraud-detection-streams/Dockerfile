# Fraud detection Kafka Streams app (Task 7). The build stage also runs the unit tests,
# so no local JDK or Maven is needed.
FROM maven:3.9.16-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --no-transfer-progress package

FROM eclipse-temurin:21.0.13.1_2-jre-noble
RUN useradd --create-home --uid 10001 fraud \
    && mkdir -p /tmp/kafka-streams && chown fraud /tmp/kafka-streams
COPY --from=build /build/target/fraud-detection.jar /app/fraud-detection.jar
USER 10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-jar", "/app/fraud-detection.jar"]
