# 네 서비스가 같은 Dockerfile을 쓴다. 어떤 서비스를 만들지는 빌드 인자 SERVICE로 정한다.
#   docker build --build-arg SERVICE=order-service -t saga-order-service .
# (멀티모듈이라 build context는 항상 저장소 루트다.)

# ---- 1단계: jar 빌드 (JDK + Gradle) ----
FROM eclipse-temurin:21-jdk AS build
ARG SERVICE
WORKDIR /workspace
COPY . .
# 테스트는 CI/로컬에서 돌리므로 이미지 빌드에서는 건너뛴다.
RUN ./gradlew :${SERVICE}:bootJar -x test --no-daemon

# ---- 2단계: 실행 (JRE만, 빌드 도구는 이미지에 남기지 않는다) ----
FROM eclipse-temurin:21-jre
ARG SERVICE
WORKDIR /app
# 버전이 붙은 jar 중 -plain이 아닌 실행 가능한 jar 하나를 app.jar로 복사한다.
COPY --from=build /workspace/${SERVICE}/build/libs/${SERVICE}-*-SNAPSHOT.jar app.jar
# root가 아닌 사용자로 실행한다.
RUN useradd --system --no-create-home app
USER app
ENTRYPOINT ["java", "-jar", "app.jar"]
