FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:21-jre
COPY --from=build /src/target/kvstore.jar /app/kvstore.jar
ENV JAVA_TOOL_OPTIONS="-Xmx512m -XX:+UseZGC -XX:+ZGenerational" KV_DATA=/data
VOLUME /data
ENTRYPOINT ["java", "-jar", "/app/kvstore.jar"]
CMD ["server"]
