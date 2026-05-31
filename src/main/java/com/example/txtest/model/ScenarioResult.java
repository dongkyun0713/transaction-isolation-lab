package com.example.txtest.model;

import java.util.List;

public record ScenarioResult(
        String name,
        String isolationLevel,
        String description,
        List<Step> steps,
        String conclusion
) {
    public record Step(
            String session,  // "A", "B", "SYSTEM"
            String sql,
            Object result,
            String note
    ) {}
}
