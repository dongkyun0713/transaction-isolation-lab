package com.example.txtest.runner;

import com.example.txtest.model.ScenarioResult;
import com.example.txtest.model.ScenarioResult.Step;
import com.example.txtest.service.TransactionScenarioService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.Callable;

@Component
public class TransactionScenarioRunner implements ApplicationRunner {

    private final TransactionScenarioService service;
    private final boolean autoRun;

    public TransactionScenarioRunner(
            TransactionScenarioService service,
            @Value("${tx-test.auto-run:true}") boolean autoRun
    ) {
        this.service = service;
        this.autoRun = autoRun;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (!autoRun) {
            return;
        }

        service.setup();

        List<Scenario> scenarios = List.of(
                new Scenario("Dirty Read", service::dirtyRead),
                new Scenario("Dirty Read 방지", service::dirtyReadPrevention),
                new Scenario("Non-repeatable Read", service::nonRepeatableRead),
                new Scenario("Non-repeatable Read 방지", service::repeatableReadPrevention),
                new Scenario("Phantom Read", service::phantomReadRc),
                new Scenario("Phantom Read 방지", service::phantomReadRr),
                new Scenario("Current Read 예외", service::phantomReadCurrentRead),
                new Scenario("FOR UPDATE", service::forUpdate),
                new Scenario("SERIALIZABLE", service::serializable)
        );

        System.out.println();
        System.out.println("============================================================");
        System.out.println("트랜잭션 격리 수준 시나리오 자동 실행");
        System.out.println("============================================================");

        for (int i = 0; i < scenarios.size(); i++) {
            Scenario scenario = scenarios.get(i);
            System.out.printf("%n[%d/%d] %s%n", i + 1, scenarios.size(), scenario.name());
            print(scenario.run());
        }

        System.out.println();
        System.out.println("============================================================");
        System.out.println("모든 시나리오 실행 완료");
        System.out.println("============================================================");
        System.out.println();
    }

    private void print(ScenarioResult result) {
        System.out.println("격리 수준: " + result.isolationLevel());
        System.out.println("목표: " + result.description());
        System.out.println();

        for (Step step : result.steps()) {
            String resultText = step.result() == null ? "" : " | 결과: " + step.result();
            String sqlText = step.sql() == null || step.sql().isBlank() ? "" : " | " + step.sql();
            System.out.printf("- 세션 %s%s%s%n", step.session(), sqlText, resultText);
            if (step.note() != null && !step.note().isBlank()) {
                System.out.println("  " + step.note());
            }
        }

        System.out.println();
        System.out.println("결론:");
        System.out.println(result.conclusion().indent(2).stripTrailing());
    }

    private record Scenario(String name, Callable<ScenarioResult> callable) {
        ScenarioResult run() throws Exception {
            return callable.call();
        }
    }
}
