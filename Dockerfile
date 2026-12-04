# Multi-stage build: Maven builds the jar (incl. gRPC/Protobuf code generation), a JRE image runs it.
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /src
# dependencies first: this layer is reused while only the sources change
COPY pom.xml .
RUN mvn -B -q dependency:go-offline -DskipTests || true
COPY src src
RUN mvn -B -q -DskipTests package

FROM eclipse-temurin:21-jre
RUN useradd --system --uid 1001 app
WORKDIR /app
COPY --from=build /src/target/leaderboard-0.0.1-SNAPSHOT.jar app.jar
USER 1001
# 8080 REST + actuator (probes, metrics), 9090 gRPC
EXPOSE 8080 9090
# heap = 60% of the container memory limit; the rest is metaspace, threads, Netty buffers
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
