FROM eclipse-temurin:25-jre-alpine
VOLUME /tmp
ARG JAR_FILE=target/shop-validator-1.0-SNAPSHOT.jar
COPY ${JAR_FILE} app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app.jar"]
