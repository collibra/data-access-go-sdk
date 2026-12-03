package com.collibra.dataaccess.sdk.services;

/** Options of {@link ImporterClient#finishImportFlow}. */
public final class FinishImportFlowOptions {
    private Boolean skipCleanup;

    /** Creates options with every setting left to the server default. */
    public FinishImportFlowOptions() {}

    /** Creates options that set whether the cleanup step is skipped. */
    public static FinishImportFlowOptions withSkipCleanup(boolean skip) {
        return new FinishImportFlowOptions().skipCleanup(skip);
    }

    /** Sets whether the cleanup step of the flow is skipped. */
    public FinishImportFlowOptions skipCleanup(boolean skip) {
        this.skipCleanup = skip;
        return this;
    }

    /** Whether cleanup is skipped, or {@code null} when not set. */
    public Boolean getSkipCleanup() {
        return skipCleanup;
    }
}
