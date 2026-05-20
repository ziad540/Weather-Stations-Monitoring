FROM maven:3.9.6-eclipse-temurin-17-alpine AS build
WORKDIR /app

# Copy pom.xml first and download dependencies to leverage Docker's layer caching
COPY pom.xml .
RUN mvn dependency:go-offline -B

# Copy source code and package into an executable fat JAR
COPY src ./src
RUN mvn clean package -DskipTests -B

# Stage 2: Create a lightweight JRE runtime image
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app

# Copy the packaged fat JAR from the build stage
COPY --from=build /app/target/weather-station-1.0.jar app.jar

# Standard JVM production-ready memory and performance tuning parameters
ENV JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC"

# Command to execute the StationLauncher main class
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar app.jar"]
