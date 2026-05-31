# Transaction Isolation Lab

Spring Boot와 MySQL InnoDB 환경에서 트랜잭션 격리 수준을 직접 재현해보는 학습용 프로젝트입니다.

애플리케이션을 실행하면 `ApplicationRunner`가 테스트 데이터를 초기화한 뒤, 각 시나리오를 순서대로 실행하고 콘솔에 결과를 출력합니다.

## 실험 내용

- Dirty Read
- Dirty Read 방지
- Non-repeatable Read
- Non-repeatable Read 방지
- Phantom Read
- REPEATABLE READ의 Current Read 예외
- `SELECT FOR UPDATE`와 Next-Key Lock
- SERIALIZABLE 격리 수준

## 기술 스택

- Java 17
- Spring Boot 3.3
- Spring Data JPA
- MySQL InnoDB
- Gradle

## 실행 준비

로컬에 MySQL이 실행 중이어야 합니다.

기본 DB 이름은 `txtest`이며, 애플리케이션 실행 시 `createDatabaseIfNotExist=true` 옵션으로 DB 생성을 시도합니다.

## 실행 방법

```bash
MYSQL_USERNAME=root MYSQL_PASSWORD=your-password ./gradlew bootRun
```

필요하면 DB 호스트, 포트, DB 이름도 환경변수로 바꿀 수 있습니다.

```bash
MYSQL_HOST=localhost \
MYSQL_PORT=3306 \
MYSQL_DATABASE=txtest \
MYSQL_USERNAME=root \
MYSQL_PASSWORD=your-password \
./gradlew bootRun
```

## 주의

`Access denied for user 'root'@'localhost'` 오류가 발생하면 컴파일 문제가 아니라 MySQL 계정 정보가 맞지 않는 것입니다.
`MYSQL_USERNAME`, `MYSQL_PASSWORD` 값을 로컬 DB 계정에 맞게 수정해 실행하면 됩니다.
