[← Home으로 돌아가기](Home)

# Spring Batch 커넥션 점유 최적화 근본 문제 해결

## 1. 개요
공인중개사 CRM 서비스에서 네이버부동산과 직방의 매물·단지 데이터를 수집하는 Spring Batch의 커넥션 점유 구조를 개선했습니다.

기존에는 API·Batch 서버 분리, OSIV 비활성화, Tasklet → Chunk 전환을 통해 HikariCP 커넥션 부족 문제를 개선했습니다. 당시 기록 기준 DB 커넥션 오류가 90% 이상 감소했습니다.

그러나 이후 코드를 다시 분석하면서 다음과 같은 추가 개선 사항을 발견했습니다.

- `chunk(1)`이지만 실제로는 한 지역의 모든 페이지를 처리
- 외부 API 호출과 `Thread.sleep()`이 Chunk 트랜잭션 안에서 실행
- 매물·단지마다 중복 여부를 개별 조회
- 페이지별 저장 성공 위치가 즉시 기록되지 않아 실패 복구에 한계 존재

이번 리팩터링에서는 **외부 API 호출과 DB 트랜잭션을 분리하고, 페이지별 저장 및 체크포인트를 도입**하는 데 집중했습니다.

> 기존 Wiki의 오류 90% 감소는 과거 개선 성과이며, 이번 리팩터링의 성능 개선 수치는 아직 측정하지 않았습니다.

---

## 2. 문제 분석

### 2.1. Chunk 크기와 실제 처리 단위의 차이

기존 Step 설정은 다음과 같았습니다.

```java
.<ScrapeStatus, ScrapeStatus>chunk(1, transactionManager)
.reader(naverLandArticleReader())
.processor(naverLandArticleProcessor())
.writer(naverLandArticleWriter())
```

`chunk(1)`은 매물 1건이 아니라 `ScrapeStatus` 1건을 의미합니다.

`ScrapeStatus`는 특정 지역·플랫폼·수집 대상의 상태를 나타내므로, 하나의 Chunk에서 해당 지역의 여러 페이지를 모두 수집했습니다.

**기존 처리 흐름**

```text
Chunk 시작
  └─ 지역별 ScrapeStatus 조회
       ├─ 외부 API 1페이지 호출 → DB 저장 → 3~7초 대기
       ├─ 외부 API 2페이지 호출 → DB 저장 → 3~7초 대기
       ├─ 외부 API 3페이지 호출 → DB 저장 → 3~7초 대기
       └─ 마지막 페이지까지 반복
  └─ Writer 실행 → Chunk 종료
```

즉, Chunk 크기는 1이지만 실제 작업 범위는 지역 전체였습니다.

### 2.2. 외부 API 호출 중 트랜잭션 유지

기존 Processor에서는 `scrapArticle()`을 실행했습니다.

```java
public ItemProcessor<ScrapeStatus, ScrapeStatus>
    naverLandArticleProcessor() {
    return naverLandScraper::scrapArticle;
}
```

이 메서드는 외부 API 호출, 데이터 변환, 중복 조회, DB 저장, `Thread.sleep()`을 반복했습니다.

일반적인 Chunk Step에서는 Processor도 Chunk 트랜잭션 안에서 실행되기 때문에, 외부 API 응답이나 다음 호출을 기다리는 동안에도 트랜잭션이 유지될 수 있었습니다.

또한 기존 저장 로직에는 `REQUIRES_NEW`가 적용되어 있었습니다.

```java
@Transactional(propagation = Propagation.REQUIRES_NEW)
public void saveArticles(List<Article> articles) {
    articleRepository.saveAll(articles);
}
```

외부 트랜잭션이 커넥션을 보유한 상태라면 별도 저장 트랜잭션에 추가 커넥션이 필요할 수 있습니다.

따라서 **DB 저장뿐 아니라 외부 API 호출을 포함한 전체 트랜잭션 경계를 재설계할 필요**가 있었습니다.

### 2.3. 반복적인 중복 조회

기존에는 매물 한 건마다 동일한 코드가 DB에 존재하는지 확인했습니다.

```java
articleRepository
    .findFirstByArticleCode(article.getArticleCode())
    .isEmpty();
```

예를 들어 한 페이지에서 100건을 수집하면 중복 확인을 위해 최대 100번의 SELECT가 실행될 수 있었습니다.

대량 수집 과정에서 불필요한 DB 접근을 줄이기 위해 일괄 조회가 필요했습니다.

---

## 3. 개선 내용

### 3.1. 외부 API 호출과 DB 트랜잭션 분리

네이버부동산과 직방의 매물·단지 Step에 `PROPAGATION_NOT_SUPPORTED`를 적용했습니다.

```java
.<ScrapeStatus, ScrapeStatus>chunk(1, transactionManager)
.transactionAttribute(
    new DefaultTransactionAttribute(
        TransactionDefinition.PROPAGATION_NOT_SUPPORTED
    )
)
```

외부 API 호출과 대기 작업을 Chunk 트랜잭션 밖에서 실행하고, 실제 DB 저장이 필요한 구간에만 별도 트랜잭션을 적용했습니다.

**개선 후 처리 흐름**

```text
지역별 ScrapeStatus 조회
        │
        ▼
외부 API 1페이지 호출
        │
        ▼
매물 데이터 변환
        │
        ▼
[DB 트랜잭션 시작]
  ├─ 기존 매물 일괄 조회
  ├─ 신규 매물 저장
  └─ 체크포인트 갱신
[COMMIT]
        │
        ▼
3~7초 대기
        │
        ▼
다음 페이지 반복
```

이 구조의 목적은 외부 API 응답 대기 중 불필요한 업무 DB 커넥션 점유를 줄이는 것입니다.

### 3.2. 페이지별 저장 및 체크포인트 관리

`ScrapePagePersistenceService`를 도입했습니다.

페이지의 매물 저장과 마지막 성공 위치 기록을 하나의 DB 트랜잭션에서 처리하도록 구성했습니다.

```java
@Transactional(transactionManager = "dataTransactionManager")
public void saveArticlePage(
    Long statusId,
    List<Article> articles,
    int nextCursor
) {
    // 기존 매물 일괄 조회 및 중복 제거

    if (!newArticles.isEmpty()) {
        articleRepository.saveAll(newArticles);
    }

    checkpoint(statusId, nextCursor);
}
```

주요 변경사항은 다음과 같습니다.

- 페이지 단위로 수집 데이터를 저장
- 저장 성공 후 체크포인트 갱신
- 저장 실패 시 체크포인트도 함께 롤백되도록 설계
- 마지막으로 커밋한 위치부터 재시도할 수 있도록 개선

예를 들어 70페이지까지 저장하고 71페이지에서 실패했다면, 다음 실행에서 71페이지부터 다시 수집하는 것을 목표로 합니다.

단, 외부 API의 페이지 구성이나 데이터 정렬이 변경될 수 있어 추가적인 누락·중복 검증이 필요합니다.

### 3.3. 매물·단지 중복 조회 최적화

매물별 개별 SELECT를 페이지별 IN 조회로 변경했습니다.

**변경 전**

```text
매물 1 → SELECT
매물 2 → SELECT
매물 3 → SELECT
...
매물 100 → SELECT
```

**변경 후**

```java
@Query("""
    SELECT a.articleCode
    FROM Article a
    WHERE a.articleCode IN :codes
    """)
Set<String> findExistingCodes(
    @Param("codes") Collection<String> codes
);
```

한 페이지에서 수집한 매물 코드를 모아 기존 코드를 일괄 조회합니다.

이후 `Set`을 사용해 기존 데이터와 페이지 내부 중복을 제거하고 신규 데이터만 저장합니다.

동일한 방식을 단지의 `complexCode` 조회에도 적용했습니다.

`saveAll()` 자체가 JDBC Batch Insert를 보장하지는 않으므로 실제 SQL 배치 실행 여부는 별도로 검증해야 합니다.

### 3.4. 플랫폼별 체크포인트 관리

플랫폼의 페이지 요청 방식에 따라 체크포인트를 구분했습니다.

| 수집 대상 | 요청 방식 | 체크포인트 |
|---|---|---|
| 네이버부동산 | 페이지 번호 | 마지막 성공 페이지 |
| 직방 매물 | Offset | 다음 요청 Offset |
| 직방 단지 | Geohash 인덱스 | 다음 처리 인덱스 |

또한 `@EntityGraph(attributePaths = "region")`을 적용해 `ScrapeStatus` 조회 시 지역 정보를 함께 가져오도록 했습니다.

이를 통해 트랜잭션 밖에서 수집 로직을 실행할 때 발생할 수 있는 Lazy Loading 문제를 방지했습니다.

---

## 4. 변경 전후 비교

| 구분 | 변경 전 | 변경 후 |
|---|---|---|
| Chunk 처리 대상 | 지역별 수집 상태 1건 | 동일 |
| 외부 API 호출 | Chunk 트랜잭션 내부 | Chunk 트랜잭션 외부 |
| DB 저장 | `REQUIRES_NEW` | 페이지별 저장 트랜잭션 |
| 중복 확인 | 매물별 SELECT | 페이지별 IN 조회 |
| 체크포인트 | 지역 처리 완료·실패 시 | 페이지 저장 성공 시 |
| 실패 복구 | 실패 페이지 정보 기반 | 마지막 커밋 위치 기반 |
| 커넥션 점유 | 장시간 점유 위험 | 점유 범위 축소를 목표로 개선 |

핵심은 **Chunk 크기를 변경하는 것이 아니라, Chunk 안에서 수행되는 작업의 트랜잭션 경계를 분리한 것**입니다.

---

## 5. 테스트 및 검증

페이지 저장 및 체크포인트 관리에 대한 단위 테스트 코드를 추가했습니다.

### 테스트 항목

- [x] 기존 매물 제외 로직 테스트 작성
- [x] 페이지 내부 중복 제거 테스트 작성
- [x] 빈 페이지 체크포인트 갱신 테스트 작성
- [x] 저장 예외 발생 시 체크포인트 호출 방지 테스트 작성
- [x] 완료·실패 상태 처리 테스트 작성

### 추가 검증 필요

- [ ] Gradle 단위 테스트 실행 및 통과 확인
- [ ] MySQL 연동 트랜잭션 롤백 테스트
- [ ] 실패 후 체크포인트 재시작 통합 테스트
- [ ] 네이버·직방 실제 API 응답 및 종료 조건 검증
- [ ] 리팩터링 전후 성능 비교

**실행 명령어**

```bash
./gradlew :batch:test --tests '*ScrapePagePersistenceServiceTest'
```

현재는 테스트 코드를 작성한 상태이며 실제 Gradle 테스트와 MySQL 통합 테스트 결과는 확인되지 않았습니다.

따라서 이번 리팩터링으로 커넥션 점유시간이나 오류율이 얼마나 감소했는지는 아직 측정되지 않았습니다.

### 향후 개선 과제

- 동시 수집 시 중복 INSERT 방지를 위한 유니크 제약 및 Upsert 적용 검토
- JDBC Batch Insert 및 저장 성능 최적화
- 외부 API 실패 시 재시도 및 종료 조건 검증
- 카카오 API를 사용하는 주소 보강 Step의 트랜잭션 구조 개선
- HikariCP Active/Pending Connections와 커넥션 획득 대기시간 측정

---

## 6. 회고

기존에는 Tasklet을 Chunk로 변경하면서 작업을 지역별 단위로 구분했습니다.

하지만 `chunk(1)`이라는 설정만으로 트랜잭션이 짧아지는 것은 아니었습니다. 실제로 하나의 Chunk에서 여러 페이지를 수집하고 외부 API 응답을 기다렸기 때문입니다.

이번 리팩터링에서는 Chunk 크기를 단순히 조정하기보다, 실제 DB 작업이 필요한 구간만 트랜잭션으로 관리하도록 변경했습니다.

또한 페이지별 저장과 체크포인트 기록을 하나의 트랜잭션으로 묶어 실패 상황에서도 데이터 정합성을 유지할 수 있도록 설계했습니다.

> **대량 배치에서는 처리하는 데이터의 개수뿐 아니라, 트랜잭션이 유지되는 범위와 커넥션의 생명주기를 함께 고려해야 합니다.**

앞으로는 전체 처리시간뿐 아니라 커넥션 점유시간, DB 부하, 실패 복구 여부까지 측정해 실제 개선 효과를 검증하고자 합니다.

---

## 관련 자료

- [배치 리팩터링 PR #1](https://github.com/sohyeonjung/JoonggaeMoa-BE/pull/1)
- [리팩터링 브랜치](https://github.com/sohyeonjung/JoonggaeMoa-BE/tree/refactor/batch-connection-optimization)
- [기존 Connection 부족 문제 해결기](https://github.com/Kernel360/KDEV4-JoonggaeMoa-BE/wiki/%F0%9F%A7%AF-Connection-%EB%B6%80%EC%A1%B1-%EB%AC%B8%EC%A0%9C-%ED%95%B4%EA%B2%B0%EA%B8%B0)
