# Build from the repository root: docker build -f tools/loadgen/Dockerfile -t kaldb/loadgen:local .
# ---- build ----
FROM maven:3-amazoncorretto-25 AS builder
WORKDIR /work/tools/loadgen
COPY tools/loadgen/pom.xml .
RUN mvn -q -e -DskipTests dependency:resolve
COPY LICENSE NOTICE /work/
COPY tools/loadgen/src ./src
RUN mvn -q -DskipTests package

# ---- run ----
FROM amazoncorretto:25 AS run
WORKDIR /app
COPY LICENSE NOTICE /usr/share/licenses/kaldb/
COPY --from=builder /work/tools/loadgen/target/tools-loadgen.jar /app/loadgen.jar
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+UseZGC"
ENTRYPOINT ["sh","-c","java $JAVA_OPTS -jar /app/loadgen.jar"]
