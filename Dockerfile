# Multi-stage build for Java Raft application
FROM gradle:8.5-jdk21 AS builder

WORKDIR /build

# Copy gradle wrapper and configuration files first for caching
COPY settings.gradle gradle.properties gradlew gradlew.bat ./
COPY gradle ./gradle

# Copy app module
COPY app/build.gradle ./app/build.gradle

# Download dependencies (cache layer)
RUN ./gradlew dependencies --no-daemon || true

# Copy source code
COPY app/src ./app/src

# Build the application
WORKDIR /build/app
RUN ../gradlew build -x test --no-daemon

# Runtime stage
FROM eclipse-temurin:21-jre-alpine

# Install iproute2 for tc (traffic control) command
RUN apk add --no-cache iproute2 bash curl

WORKDIR /app

# Copy built JAR from builder
COPY --from=builder /build/app/build/libs/*.jar app.jar

# Create data directory
RUN mkdir -p /app/data

# Expose port (will be overridden by docker-compose)
EXPOSE 8001

# Script to run the application
COPY docker-entrypoint.sh /app/
RUN chmod +x /app/docker-entrypoint.sh

ENTRYPOINT ["/app/docker-entrypoint.sh"]
