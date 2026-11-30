FROM maven:3.9.12-eclipse-temurin-21 AS build
WORKDIR /build
COPY . .
RUN mvn -B -DskipTests package

FROM eclipse-temurin:21-jre AS runtime
WORKDIR /app
RUN mkdir /data && chown 10001:10001 /data
USER 10001:10001
ENTRYPOINT ["java","-jar","/app/service.jar"]

FROM runtime AS config-server
COPY --from=build /build/config-server/target/config-server-1.0.0.jar /app/service.jar
FROM runtime AS ticket-service
COPY --from=build /build/ticket-service/target/ticket-service-1.0.0.jar /app/service.jar
FROM runtime AS technical-service
COPY --from=build /build/technical-service/target/technical-service-1.0.0.jar /app/service.jar
FROM runtime AS financial-service
COPY --from=build /build/financial-service/target/financial-service-1.0.0.jar /app/service.jar
