# Stage 1: Build Stage (Upgraded to Java 21)
FROM maven:3.9.6-eclipse-temurin-21-alpine AS build
WORKDIR /app

# 1. Copy the parent pom.xml from the project root FIRST
COPY pom.xml .

# 2. Copy the child pom.xml into its specific module folder
COPY weather-station/pom.xml ./weather-station/

# 3. Step INTO the child module folder before running Maven commands
WORKDIR /app/weather-station

# 4. Resolve dependencies
RUN mvn dependency:resolve-plugins dependency:resolve -B

# 5. Copy the child module's source code
COPY weather-station/src ./src

# 6. Build the executable fat JAR
RUN mvn clean package -DskipTests -B

# Stage 2: Create a lightweight JRE runtime image (Upgraded to Java 21)
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

# 7. Copy the packaged fat JAR from the build stage
COPY --from=build /app/weather-station/target/weather-station-*.jar app.jar

# Standard JVM production-ready memory and performance tuning parameters
ENV JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC"

# Command to execute the StationLauncher main class
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar app.jar"]