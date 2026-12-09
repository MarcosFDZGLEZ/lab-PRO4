# Se compila durante la PREPARACIÓN (docker compose build), nunca en clase.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
# Los tests (TopologyTestDriver) se ejecutan aquí: si la lógica de ventanas falla, el build falla.
RUN mvn -q -B package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/target/lab-streams.jar /app/lab-streams.jar
ENTRYPOINT ["java", "-jar", "/app/lab-streams.jar"]
