package com.example.txtest.service;

import com.example.txtest.entity.Account;
import com.example.txtest.entity.OrderEntity;
import com.example.txtest.model.ScenarioResult;
import com.example.txtest.model.ScenarioResult.Step;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import jakarta.persistence.PersistenceContext;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class TransactionScenarioService {

    private final PlatformTransactionManager transactionManager;

    @PersistenceContext
    private EntityManager entityManager;

    public TransactionScenarioService(PlatformTransactionManager transactionManager) {
        this.transactionManager = transactionManager;
    }

    // ========== SETUP ==========

    public void setup() {
        tx(TransactionDefinition.ISOLATION_DEFAULT).executeWithoutResult(status -> {
            entityManager.createNativeQuery("DELETE FROM orders").executeUpdate();
            entityManager.createNativeQuery("DELETE FROM account").executeUpdate();
            entityManager.persist(new Account(1L, "kim", 10000));
            entityManager.persist(new OrderEntity(5000));
            entityManager.persist(new OrderEntity(10000));
            entityManager.persist(new OrderEntity(15000));
            entityManager.persist(new OrderEntity(30000));
            entityManager.flush();
        });
    }

    // ========== HELPERS ==========

    private TransactionTemplate tx(int isolationLevel) {
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        template.setIsolationLevel(isolationLevel);
        return template;
    }

    private List<Step> newSteps() {
        return Collections.synchronizedList(new ArrayList<>());
    }

    private Step step(String session, String sql, Object result, String note) {
        return new Step(session, sql, result, note);
    }

    private void resetAccount(int balance) {
        tx(TransactionDefinition.ISOLATION_DEFAULT).executeWithoutResult(status -> {
            Account account = entityManager.find(Account.class, 1L);
            if (account == null) {
                entityManager.persist(new Account(1L, "kim", balance));
            } else {
                account.changeBalance(balance);
            }
            entityManager.flush();
            entityManager.clear();
        });
    }

    private void resetOrders() {
        tx(TransactionDefinition.ISOLATION_DEFAULT).executeWithoutResult(status -> {
            entityManager.createNativeQuery("DELETE FROM orders").executeUpdate();
            entityManager.persist(new OrderEntity(5000));
            entityManager.persist(new OrderEntity(10000));
            entityManager.persist(new OrderEntity(15000));
            entityManager.persist(new OrderEntity(30000));
            entityManager.flush();
            entityManager.clear();
        });
    }

    private int readBalance() {
        return entityManager.find(Account.class, 1L).getBalance();
    }

    private List<Integer> readOrdersByRange(int min, int max, boolean forUpdate) {
        if (forUpdate) {
            return entityManager.createQuery("""
                            SELECT o
                            FROM OrderEntity o
                            WHERE o.amount BETWEEN :min AND :max
                            ORDER BY o.amount
                            """, OrderEntity.class)
                    .setParameter("min", min)
                    .setParameter("max", max)
                    .setLockMode(LockModeType.PESSIMISTIC_WRITE)
                    .getResultList()
                    .stream()
                    .map(OrderEntity::getAmount)
                    .toList();
        }

        return entityManager.createQuery("""
                        SELECT o.amount
                        FROM OrderEntity o
                        WHERE o.amount BETWEEN :min AND :max
                        ORDER BY o.amount
                        """, Integer.class)
                .setParameter("min", min)
                .setParameter("max", max)
                .getResultList();
    }

    private void run(Thread sessionA, Thread sessionB, AtomicReference<Exception> error) throws Exception {
        sessionA.start();
        sessionB.start();
        sessionA.join(10_000);
        sessionB.join(10_000);

        if (sessionA.isAlive() || sessionB.isAlive()) {
            throw new IllegalStateException("시나리오 실행 시간이 초과되었습니다.");
        }
        if (error.get() != null) {
            throw error.get();
        }
    }

    // ========== TEST 1: DIRTY READ (READ UNCOMMITTED) ==========

    public ScenarioResult dirtyRead() throws Exception {
        resetAccount(10000);
        List<Step> steps = newSteps();

        AtomicInteger bFirstRead = new AtomicInteger(-1);
        AtomicInteger bSecondRead = new AtomicInteger(-1);
        AtomicReference<Exception> error = new AtomicReference<>();

        CountDownLatch aFlushed = new CountDownLatch(1);
        CountDownLatch bReadDone = new CountDownLatch(1);
        CountDownLatch aRolledBack = new CountDownLatch(1);

        Thread sessionA = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_READ_UNCOMMITTED).executeWithoutResult(status -> {
                    Account account = entityManager.find(Account.class, 1L);
                    account.changeBalance(0);
                    entityManager.flush();
                    steps.add(step("A", "account.changeBalance(0); entityManager.flush();", null,
                            "A가 balance를 0으로 변경하고 flush — 아직 COMMIT 안 함"));

                    aFlushed.countDown();
                    await(bReadDone);

                    status.setRollbackOnly();
                    steps.add(step("A", "status.setRollbackOnly()", null, "A가 롤백 — flush된 변경 취소"));
                    aRolledBack.countDown();
                });
            } catch (Exception e) {
                error.set(e);
                aFlushed.countDown();
                aRolledBack.countDown();
            }
        });

        Thread sessionB = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_READ_UNCOMMITTED).executeWithoutResult(status -> {
                    await(aFlushed);

                    bFirstRead.set(readBalance());
                    steps.add(step("B", "entityManager.find(Account.class, 1L).getBalance()", bFirstRead.get(),
                            bFirstRead.get() == 0
                                    ? "Dirty Read 발생! A의 미커밋 flush 값(0)을 읽었음"
                                    : "A의 미커밋 값을 읽지 못함"));

                    bReadDone.countDown();
                    await(aRolledBack);

                    entityManager.clear();
                    bSecondRead.set(readBalance());
                    steps.add(step("B", "entityManager.clear(); entityManager.find(...)", bSecondRead.get(),
                            "A 롤백 후 재조회 — 실제 확정 값: " + bSecondRead.get()));
                });
            } catch (Exception e) {
                error.set(e);
                bReadDone.countDown();
            }
        });

        run(sessionA, sessionB, error);

        return new ScenarioResult(
                "Dirty Read",
                "READ UNCOMMITTED + JPA flush",
                "A가 flush했지만 커밋하지 않은 변경값을 B가 읽을 수 있는지 확인",
                steps,
                String.format("B 첫 번째 조회: %d (A의 미커밋 flush 값)%nB 두 번째 조회: %d (A 롤백 후 복구된 값)%n→ flush는 SQL을 DB에 보내지만 commit은 아님",
                        bFirstRead.get(), bSecondRead.get()));
    }

    // ========== TEST 2: DIRTY READ 방지 (READ COMMITTED) ==========

    public ScenarioResult dirtyReadPrevention() throws Exception {
        resetAccount(10000);
        List<Step> steps = newSteps();

        AtomicInteger bRead = new AtomicInteger(-1);
        AtomicReference<Exception> error = new AtomicReference<>();

        CountDownLatch aFlushed = new CountDownLatch(1);
        CountDownLatch bReadDone = new CountDownLatch(1);

        Thread sessionA = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_READ_COMMITTED).executeWithoutResult(status -> {
                    Account account = entityManager.find(Account.class, 1L);
                    account.changeBalance(0);
                    entityManager.flush();
                    steps.add(step("A", "account.changeBalance(0); entityManager.flush();", null,
                            "A가 balance를 0으로 변경하고 flush — 아직 COMMIT 안 함"));

                    aFlushed.countDown();
                    await(bReadDone);

                    status.setRollbackOnly();
                    steps.add(step("A", "status.setRollbackOnly()", null, "A가 롤백"));
                });
            } catch (Exception e) {
                error.set(e);
                aFlushed.countDown();
            }
        });

        Thread sessionB = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_READ_COMMITTED).executeWithoutResult(status -> {
                    await(aFlushed);

                    bRead.set(readBalance());
                    steps.add(step("B", "entityManager.find(Account.class, 1L).getBalance()", bRead.get(),
                            bRead.get() == 10000
                                    ? "Dirty Read 방지! A의 미커밋 flush 값은 보이지 않음"
                                    : "예상과 다른 결과: " + bRead.get()));

                    bReadDone.countDown();
                });
            } catch (Exception e) {
                error.set(e);
                bReadDone.countDown();
            }
        });

        run(sessionA, sessionB, error);

        return new ScenarioResult(
                "Dirty Read 방지",
                "READ COMMITTED + JPA flush",
                "READ COMMITTED에서 A가 flush했지만 커밋하지 않은 변경값을 B가 읽지 못하는지 확인",
                steps,
                String.format("B 조회 결과: %d%n→ flush된 SQL이라도 커밋 전이면 READ COMMITTED에서는 보이지 않음", bRead.get()));
    }

    // ========== TEST 3: NON-REPEATABLE READ (READ COMMITTED) ==========

    public ScenarioResult nonRepeatableRead() throws Exception {
        resetAccount(10000);
        List<Step> steps = newSteps();

        AtomicInteger bFirstRead = new AtomicInteger(-1);
        AtomicInteger bSecondRead = new AtomicInteger(-1);
        AtomicReference<Exception> error = new AtomicReference<>();

        CountDownLatch bFirstReadDone = new CountDownLatch(1);
        CountDownLatch aCommitted = new CountDownLatch(1);

        Thread sessionB = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_READ_COMMITTED).executeWithoutResult(status -> {
                    bFirstRead.set(readBalance());
                    steps.add(step("B", "entityManager.find(Account.class, 1L)", bFirstRead.get(),
                            "B의 첫 번째 조회 — 엔티티가 1차 캐시에 저장됨"));

                    bFirstReadDone.countDown();
                    await(aCommitted);

                    entityManager.clear();
                    bSecondRead.set(readBalance());
                    steps.add(step("B", "entityManager.clear(); entityManager.find(...)", bSecondRead.get(),
                            bFirstRead.get() != bSecondRead.get()
                                    ? "Non-repeatable Read 발생! 1차 캐시를 비우고 DB를 다시 읽자 결과가 바뀜"
                                    : "값이 동일"));
                });
            } catch (Exception e) {
                error.set(e);
                bFirstReadDone.countDown();
            }
        });

        Thread sessionA = new Thread(() -> {
            try {
                await(bFirstReadDone);
                tx(TransactionDefinition.ISOLATION_READ_COMMITTED).executeWithoutResult(status -> {
                    Account account = entityManager.find(Account.class, 1L);
                    account.changeBalance(5000);
                    entityManager.flush();
                    steps.add(step("A", "account.changeBalance(5000); entityManager.flush();", null,
                            "A가 balance를 5000으로 변경하고 flush"));
                });
                steps.add(step("A", "COMMIT", null, "A가 커밋 완료"));
                aCommitted.countDown();
            } catch (Exception e) {
                error.set(e);
                aCommitted.countDown();
            }
        });

        run(sessionA, sessionB, error);

        return new ScenarioResult(
                "Non-repeatable Read",
                "READ COMMITTED + JPA clear",
                "B가 같은 트랜잭션에서 같은 row를 두 번 조회할 때 A의 커밋으로 인해 결과가 바뀌는지 확인",
                steps,
                String.format("B 첫 번째 조회: %d%nB 두 번째 조회: %d%n→ JPA 1차 캐시를 clear해야 DB 격리 수준에 따른 변화를 관찰할 수 있음",
                        bFirstRead.get(), bSecondRead.get()));
    }

    // ========== TEST 4: NON-REPEATABLE READ 방지 (REPEATABLE READ) ==========

    public ScenarioResult repeatableReadPrevention() throws Exception {
        resetAccount(10000);
        List<Step> steps = newSteps();

        AtomicInteger bFirstRead = new AtomicInteger(-1);
        AtomicInteger bSecondRead = new AtomicInteger(-1);
        AtomicReference<Exception> error = new AtomicReference<>();

        CountDownLatch bFirstReadDone = new CountDownLatch(1);
        CountDownLatch aCommitted = new CountDownLatch(1);

        Thread sessionB = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    bFirstRead.set(readBalance());
                    steps.add(step("B", "entityManager.find(Account.class, 1L)", bFirstRead.get(),
                            "B의 첫 번째 조회 — 이 시점의 DB 스냅샷과 JPA 1차 캐시가 생김"));

                    bFirstReadDone.countDown();
                    await(aCommitted);

                    entityManager.clear();
                    bSecondRead.set(readBalance());
                    steps.add(step("B", "entityManager.clear(); entityManager.find(...)", bSecondRead.get(),
                            bFirstRead.get() == bSecondRead.get()
                                    ? "Non-repeatable Read 방지! 1차 캐시를 비워도 DB 스냅샷 값 유지"
                                    : "예상치 못하게 값이 바뀜: " + bSecondRead.get()));
                });
            } catch (Exception e) {
                error.set(e);
                bFirstReadDone.countDown();
            }
        });

        Thread sessionA = new Thread(() -> {
            try {
                await(bFirstReadDone);
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    Account account = entityManager.find(Account.class, 1L);
                    account.changeBalance(5000);
                    entityManager.flush();
                    steps.add(step("A", "account.changeBalance(5000); entityManager.flush();", null,
                            "A가 balance를 5000으로 변경하고 flush"));
                });
                steps.add(step("A", "COMMIT", null, "A가 커밋 완료 (실제 DB에는 5000으로 반영됨)"));
                aCommitted.countDown();
            } catch (Exception e) {
                error.set(e);
                aCommitted.countDown();
            }
        });

        run(sessionA, sessionB, error);

        return new ScenarioResult(
                "Non-repeatable Read 방지",
                "REPEATABLE READ + JPA clear",
                "REPEATABLE READ에서 A가 커밋해도 B의 조회 결과가 트랜잭션 시작 시점 스냅샷으로 유지되는지 확인",
                steps,
                String.format("B 첫 번째 조회: %d%nB 두 번째 조회: %d%n→ JPA 1차 캐시를 비워도 REPEATABLE READ의 MVCC 스냅샷이 유지됨",
                        bFirstRead.get(), bSecondRead.get()));
    }

    // ========== TEST 5: PHANTOM READ (READ COMMITTED) ==========

    public ScenarioResult phantomReadRc() throws Exception {
        resetOrders();
        List<Step> steps = newSteps();

        AtomicReference<List<Integer>> bFirstRead = new AtomicReference<>();
        AtomicReference<List<Integer>> bSecondRead = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();

        CountDownLatch bFirstReadDone = new CountDownLatch(1);
        CountDownLatch aCommitted = new CountDownLatch(1);

        Thread sessionB = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_READ_COMMITTED).executeWithoutResult(status -> {
                    List<Integer> first = readOrdersByRange(10000, 20000, false);
                    bFirstRead.set(first);
                    steps.add(step("B", "JPQL: amount BETWEEN 10000 AND 20000", first,
                            "B의 첫 번째 조회: " + first.size() + "건"));

                    bFirstReadDone.countDown();
                    await(aCommitted);

                    entityManager.clear();
                    List<Integer> second = readOrdersByRange(10000, 20000, false);
                    bSecondRead.set(second);
                    steps.add(step("B", "entityManager.clear(); JPQL range query", second,
                            second.size() > first.size()
                                    ? "Phantom Read 발생! " + first.size() + "건 → " + second.size() + "건"
                                    : "건수 동일"));
                });
            } catch (Exception e) {
                error.set(e);
                bFirstReadDone.countDown();
            }
        });

        Thread sessionA = new Thread(() -> {
            try {
                await(bFirstReadDone);
                tx(TransactionDefinition.ISOLATION_READ_COMMITTED).executeWithoutResult(status -> {
                    entityManager.persist(new OrderEntity(12000));
                    entityManager.flush();
                    steps.add(step("A", "entityManager.persist(new OrderEntity(12000)); entityManager.flush();", null,
                            "A가 조건 범위에 해당하는 12000 INSERT 후 flush"));
                });
                steps.add(step("A", "COMMIT", null, "A가 커밋 완료"));
                aCommitted.countDown();
            } catch (Exception e) {
                error.set(e);
                aCommitted.countDown();
            }
        });

        run(sessionA, sessionB, error);

        return new ScenarioResult(
                "Phantom Read",
                "READ COMMITTED",
                "A가 조건에 맞는 row를 INSERT 후 커밋하면 B의 두 번째 조회 결과가 늘어나는지 확인",
                steps,
                String.format("B 첫 번째 조회: %d건 %s%nB 두 번째 조회: %d건 %s%n→ 조건에 맞는 새로운 row가 유령처럼 나타남",
                        bFirstRead.get().size(), bFirstRead.get(),
                        bSecondRead.get().size(), bSecondRead.get()));
    }

    // ========== TEST 6: PHANTOM READ 방지 — 일반 SELECT (REPEATABLE READ) ==========

    public ScenarioResult phantomReadRr() throws Exception {
        resetOrders();
        List<Step> steps = newSteps();

        AtomicReference<List<Integer>> bFirstRead = new AtomicReference<>();
        AtomicReference<List<Integer>> bSecondRead = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();

        CountDownLatch bFirstReadDone = new CountDownLatch(1);
        CountDownLatch aCommitted = new CountDownLatch(1);

        Thread sessionB = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    List<Integer> first = readOrdersByRange(10000, 20000, false);
                    bFirstRead.set(first);
                    steps.add(step("B", "JPQL: amount BETWEEN 10000 AND 20000", first,
                            "B의 첫 번째 조회: " + first.size() + "건 — 스냅샷 고정"));

                    bFirstReadDone.countDown();
                    await(aCommitted);

                    entityManager.clear();
                    List<Integer> second = readOrdersByRange(10000, 20000, false);
                    bSecondRead.set(second);
                    steps.add(step("B", "entityManager.clear(); JPQL range query", second,
                            second.size() == first.size()
                                    ? "Phantom Read 방지! MVCC 스냅샷 유지"
                                    : "Phantom Read 발생"));
                });
            } catch (Exception e) {
                error.set(e);
                bFirstReadDone.countDown();
            }
        });

        Thread sessionA = new Thread(() -> {
            try {
                await(bFirstReadDone);
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    entityManager.persist(new OrderEntity(12000));
                    entityManager.flush();
                    steps.add(step("A", "entityManager.persist(new OrderEntity(12000)); entityManager.flush();", null,
                            "A가 12000 INSERT — A의 INSERT 자체는 성공함"));
                });
                steps.add(step("A", "COMMIT", null, "A가 커밋 완료"));
                aCommitted.countDown();
            } catch (Exception e) {
                error.set(e);
                aCommitted.countDown();
            }
        });

        run(sessionA, sessionB, error);

        return new ScenarioResult(
                "Phantom Read 방지 (일반 SELECT)",
                "REPEATABLE READ",
                "REPEATABLE READ에서 일반 SELECT는 스냅샷을 유지하여 Phantom Read를 방지하는지 확인",
                steps,
                String.format("B 첫 번째 조회: %d건 %s%nB 두 번째 조회: %d건 %s%n→ A의 INSERT는 커밋됐지만 B의 트랜잭션 스냅샷에는 보이지 않음",
                        bFirstRead.get().size(), bFirstRead.get(),
                        bSecondRead.get().size(), bSecondRead.get()));
    }

    // ========== TEST 7: REPEATABLE READ의 Current Read 예외 ==========

    public ScenarioResult phantomReadCurrentRead() throws Exception {
        resetOrders();
        List<Step> steps = newSteps();

        AtomicReference<List<Integer>> bFirstRead = new AtomicReference<>();
        AtomicInteger bUpdatedRows = new AtomicInteger(-1);
        AtomicReference<List<Integer>> bSecondRead = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();

        CountDownLatch bFirstReadDone = new CountDownLatch(1);
        CountDownLatch aCommitted = new CountDownLatch(1);

        Thread sessionB = new Thread(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    List<Integer> first = readOrdersByRange(11000, 13000, false);
                    bFirstRead.set(first);
                    steps.add(step("B", "JPQL: amount BETWEEN 11000 AND 13000", first,
                            "B의 첫 번째 일반 SELECT: " + first.size() + "건 — 스냅샷 생성"));

                    bFirstReadDone.countDown();
                    await(aCommitted);

                    int updatedRows = entityManager.createNativeQuery("""
                                    UPDATE orders
                                    SET amount = 12001
                                    WHERE amount = 12000
                                    """)
                            .executeUpdate();
                    bUpdatedRows.set(updatedRows);
                    steps.add(step("B", "UPDATE orders SET amount = 12001 WHERE amount = 12000", updatedRows,
                            "UPDATE는 Current Read라서 A가 커밋한 최신 row를 찾아 변경함"));

                    entityManager.clear();
                    List<Integer> second = readOrdersByRange(11000, 13000, false);
                    bSecondRead.set(second);
                    steps.add(step("B", "entityManager.clear(); JPQL range query", second,
                            second.size() > first.size()
                                    ? "B가 직접 변경한 row가 같은 트랜잭션의 일반 SELECT에도 나타남"
                                    : "건수 동일"));
                });
            } catch (Exception e) {
                error.set(e);
                bFirstReadDone.countDown();
            }
        });

        Thread sessionA = new Thread(() -> {
            try {
                await(bFirstReadDone);
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    entityManager.persist(new OrderEntity(12000));
                    entityManager.flush();
                    steps.add(step("A", "entityManager.persist(new OrderEntity(12000)); entityManager.flush();", null,
                            "A가 B의 첫 스냅샷에는 없던 12000 row를 INSERT"));
                });
                steps.add(step("A", "COMMIT", null, "A가 커밋 완료"));
                aCommitted.countDown();
            } catch (Exception e) {
                error.set(e);
                aCommitted.countDown();
            }
        });

        run(sessionB, sessionA, error);

        return new ScenarioResult(
                "REPEATABLE READ의 Current Read 예외",
                "REPEATABLE READ + UPDATE",
                "일반 SELECT 스냅샷에는 없던 row를 같은 트랜잭션의 UPDATE가 Current Read로 찾아 변경하는지 확인",
                steps,
                String.format("B 첫 번째 일반 SELECT: %d건 %s%nB UPDATE 영향 row 수: %d%nB 두 번째 일반 SELECT: %d건 %s%n→ REPEATABLE READ에서도 UPDATE 같은 Current Read는 최신 커밋 데이터를 기준으로 동작하고, 내가 변경한 row는 이후 조회에 보일 수 있음",
                        bFirstRead.get().size(), bFirstRead.get(),
                        bUpdatedRows.get(),
                        bSecondRead.get().size(), bSecondRead.get()));
    }

    // ========== TEST 8: FOR UPDATE로 Phantom Read 방지 (REPEATABLE READ) ==========

    public ScenarioResult forUpdate() throws Exception {
        resetOrders();
        List<Step> steps = newSteps();

        AtomicBoolean aWasBlocked = new AtomicBoolean(false);
        AtomicReference<Exception> error = new AtomicReference<>();
        ExecutorService executor = Executors.newFixedThreadPool(2);

        CountDownLatch bLocked = new CountDownLatch(1);
        CountDownLatch bCanCommit = new CountDownLatch(1);

        Future<?> bFuture = executor.submit(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    List<Integer> bResult = readOrdersByRange(10000, 20000, true);
                    steps.add(step("B",
                            "JPQL range query + LockModeType.PESSIMISTIC_WRITE",
                            bResult,
                            "B가 SELECT FOR UPDATE로 배타락 + Next-Key Lock 획득: " + bResult.size() + "건"));

                    bLocked.countDown();
                    await(bCanCommit);
                });
                steps.add(step("B", "COMMIT", null, "B가 커밋 — 락 해제"));
            } catch (Exception e) {
                error.set(e);
                bLocked.countDown();
            }
        });

        bLocked.await(5, TimeUnit.SECONDS);

        Future<?> aFuture = executor.submit(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_REPEATABLE_READ).executeWithoutResult(status -> {
                    steps.add(step("A", "entityManager.persist(new OrderEntity(12000)); entityManager.flush();", null,
                            "A가 INSERT 시도 중... (B의 Next-Key Lock 범위에 해당)"));
                    entityManager.persist(new OrderEntity(12000));
                    entityManager.flush();
                    steps.add(step("A", "flush 완료", null, "B 커밋 후 A의 INSERT flush 완료"));
                });
                steps.add(step("A", "COMMIT", null, "A가 커밋"));
            } catch (Exception e) {
                error.set(e);
            }
        });

        Thread.sleep(500);
        aWasBlocked.set(!aFuture.isDone());
        steps.add(step("SYSTEM", "", null,
                aWasBlocked.get()
                        ? "A의 INSERT가 B의 Next-Key Lock에 의해 대기 중"
                        : "A의 INSERT가 즉시 완료됨"));

        bCanCommit.countDown();
        bFuture.get(5, TimeUnit.SECONDS);
        aFuture.get(5, TimeUnit.SECONDS);
        executor.shutdownNow();

        if (error.get() != null) {
            throw error.get();
        }

        return new ScenarioResult(
                "FOR UPDATE로 Phantom Read 방지",
                "REPEATABLE READ + PESSIMISTIC_WRITE",
                "B의 PESSIMISTIC_WRITE 조회가 A의 INSERT를 블로킹하는지 확인",
                steps,
                String.format("A의 INSERT 블로킹 여부: %s%n→ JPA의 LockModeType.PESSIMISTIC_WRITE는 Hibernate에서 SELECT ... FOR UPDATE로 변환됨",
                        aWasBlocked.get() ? "블로킹 발생" : "블로킹 없음"));
    }

    // ========== TEST 9: SERIALIZABLE ==========

    public ScenarioResult serializable() throws Exception {
        resetOrders();
        List<Step> steps = newSteps();

        AtomicBoolean aWasBlocked = new AtomicBoolean(false);
        AtomicReference<Exception> error = new AtomicReference<>();
        ExecutorService executor = Executors.newFixedThreadPool(2);

        CountDownLatch bSelected = new CountDownLatch(1);
        CountDownLatch bCanCommit = new CountDownLatch(1);

        Future<?> bFuture = executor.submit(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_SERIALIZABLE).executeWithoutResult(status -> {
                    List<Integer> bResult = readOrdersByRange(10000, 20000, false);
                    steps.add(step("B",
                            "JPQL range query",
                            bResult,
                            "B가 일반 SELECT 실행 — SERIALIZABLE에서는 공유락으로 동작 가능: " + bResult.size() + "건"));

                    bSelected.countDown();
                    await(bCanCommit);
                });
                steps.add(step("B", "COMMIT", null, "B가 커밋 — 락 해제"));
            } catch (Exception e) {
                error.set(e);
                bSelected.countDown();
            }
        });

        bSelected.await(5, TimeUnit.SECONDS);

        Future<?> aFuture = executor.submit(() -> {
            try {
                tx(TransactionDefinition.ISOLATION_SERIALIZABLE).executeWithoutResult(status -> {
                    steps.add(step("A", "entityManager.persist(new OrderEntity(12000)); entityManager.flush();", null,
                            "A가 INSERT 시도 중... (B의 SERIALIZABLE 조회 범위에 해당)"));
                    entityManager.persist(new OrderEntity(12000));
                    entityManager.flush();
                    steps.add(step("A", "flush 완료", null, "B 커밋 후 A의 INSERT flush 완료"));
                });
                steps.add(step("A", "COMMIT", null, "A가 커밋"));
            } catch (Exception e) {
                error.set(e);
            }
        });

        Thread.sleep(500);
        aWasBlocked.set(!aFuture.isDone());
        steps.add(step("SYSTEM", "", null,
                aWasBlocked.get()
                        ? "A의 INSERT가 B의 SERIALIZABLE 조회에 의해 대기 중"
                        : "A의 INSERT가 즉시 완료됨"));

        bCanCommit.countDown();
        bFuture.get(5, TimeUnit.SECONDS);
        aFuture.get(5, TimeUnit.SECONDS);
        executor.shutdownNow();

        if (error.get() != null) {
            throw error.get();
        }

        return new ScenarioResult(
                "SERIALIZABLE 격리",
                "SERIALIZABLE",
                "SERIALIZABLE에서 B의 일반 SELECT도 A의 INSERT를 블로킹하는지 확인",
                steps,
                String.format("A의 INSERT 블로킹 여부: %s%n→ SERIALIZABLE은 가장 강한 격리 수준이지만 동시성이 크게 떨어질 수 있음",
                        aWasBlocked.get() ? "블로킹 발생" : "블로킹 없음"));
    }

    private void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
