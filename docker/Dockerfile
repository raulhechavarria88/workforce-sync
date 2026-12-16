# Runtime image for either service, built from its Spring Boot jar:
#   ./gradlew :hr-source-service:bootJar
#   docker build -f docker/Dockerfile --build-arg MODULE=hr-source-service -t workforce-sync/hr-source-service .
# Layers are split so a code change only rebuilds the small application layer, not the dependencies.
FROM eclipse-temurin:21-jre-alpine AS extract
ARG MODULE
WORKDIR /work
# The executable jar; the "-plain" jar Gradle also builds does not end in a digit or T.
COPY ${MODULE}/build/libs/${MODULE}-*[0-9T].jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --launcher --destination extracted

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S app && adduser -S -G app app
WORKDIR /app
COPY --from=extract /work/extracted/dependencies/ ./
COPY --from=extract /work/extracted/spring-boot-loader/ ./
COPY --from=extract /work/extracted/snapshot-dependencies/ ./
COPY --from=extract /work/extracted/application/ ./
USER app
EXPOSE 8081 8082
# Size the heap from the container memory limit, not the node's.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
