FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY build/libs/dashboard-*.jar app.jar
EXPOSE 8082
ENTRYPOINT ["java", "-jar", "app.jar"]
