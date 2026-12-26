FROM eclipse-temurin:17-jre

WORKDIR /app

COPY target/deferx-bench-lab-demo-*.jar /app/app.jar

ENV SERVER_PORT=8080 \
    JAVA_OPTS="-Xms256m -Xmx512m"

EXPOSE 8080

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/app.jar"]
