FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY notifications-core/pom.xml notifications-core/pom.xml
COPY notifications-api/pom.xml notifications-api/pom.xml
COPY notifications-core/src notifications-core/src
COPY notifications-api/src notifications-api/src
RUN mvn -B -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/notifications-api/target/notifications-api-1.0.0.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
