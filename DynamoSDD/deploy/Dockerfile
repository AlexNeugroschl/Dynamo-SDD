FROM eclipse-temurin:21.0.13.1_2-jre-jammy
WORKDIR /app
COPY target/dynamo.jar /app/dynamo.jar
COPY deploy/nodes /app/config
RUN mkdir -p /app/data && chown -R 10001:10001 /app
USER 10001:10001
ENTRYPOINT ["java", "-jar", "/app/dynamo.jar"]
CMD ["--config", "/app/config/n1.json"]
