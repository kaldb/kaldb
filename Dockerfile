FROM maven:3-amazoncorretto-25 AS build
COPY . /work/
RUN cd /work; mvn package -DskipTests

FROM amazoncorretto:25
COPY LICENSE NOTICE /usr/share/licenses/kaldb/
COPY --from=build /work/astra/target/astra.jar /
COPY --from=build /work/config/config.yaml /
ENTRYPOINT [ "java", "--enable-preview", "-jar", "./astra.jar", "config.yaml" ]
