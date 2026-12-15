# syntax=docker/dockerfile:1

# ---- build ---------------------------------------------------------------
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
COPY service/pom.xml service/
COPY loadtest/pom.xml loadtest/
RUN chmod +x mvnw && ./mvnw -B -ntp -q -pl service -am dependency:go-offline -Dlean
COPY service/src service/src
# -Dlean leaves the embedded PostgreSQL binaries out: containers talk to RDS and SQS.
RUN ./mvnw -B -ntp -q -pl service -am package -DskipTests -Dlean \
 && java -Djarmode=tools -jar service/target/shippulse-service-1.0.0.jar extract --layers --launcher --destination /layers

# ---- run -----------------------------------------------------------------
FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 shippulse
WORKDIR /app
COPY --from=build /layers/dependencies/ ./
COPY --from=build /layers/spring-boot-loader/ ./
COPY --from=build /layers/snapshot-dependencies/ ./
COPY --from=build /layers/application/ ./
USER shippulse
EXPOSE 8080
ENV SPRING_PROFILES_ACTIVE=aws \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
