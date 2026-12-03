package com.collibra.dataaccess.sdk.services;

/** Options of {@link ExporterClient#fetchExportAccessControls}. */
public final class FetchExportAccessControlsOptions {
    private int startSequenceId;
    private Integer lastSequenceId;

    /** Creates options that fetch from the beginning, until a page comes back empty. */
    public FetchExportAccessControlsOptions() {}

    /** Sets the sequence id after which fetching starts; zero by default. */
    public FetchExportAccessControlsOptions startSequenceId(int startSequenceId) {
        this.startSequenceId = startSequenceId;
        return this;
    }

    /** Stops fetching once a page ends at this sequence id. */
    public FetchExportAccessControlsOptions lastSequenceId(int lastSequenceId) {
        this.lastSequenceId = lastSequenceId;
        return this;
    }

    /** The sequence id after which fetching starts. */
    public int getStartSequenceId() {
        return startSequenceId;
    }

    /** The sequence id at which fetching stops, or {@code null} when not set. */
    public Integer getLastSequenceId() {
        return lastSequenceId;
    }
}
