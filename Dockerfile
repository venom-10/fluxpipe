FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp test -DskipTests
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package
FROM eclipse-temurin:21-jre
COPY --from=build /app/target/fluxpipe-1.0.0.jar /app.jar
USER 10001
ENTRYPOINT ["java","-XX:MaxRAMPercentage=60","-jar","/app.jar"]
