package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.List;

import com.collibra.dataaccess.sdk.types.AccessControlAction;

/** Options of {@link ExporterClient#startExportFlow}. */
public final class ExportOptions {
    private boolean onlyOutOfSync;
    private List<AccessControlAction> supportsDiffActionsOnExport = List.of();

    /** Creates the default options: export everything, without diff support. */
    public ExportOptions() {}

    /** Creates options that only export the access controls that are out of sync. */
    public static ExportOptions outOfSyncOnly() {
        return new ExportOptions().onlyOutOfSync(true);
    }

    /** Creates options that declare the actions for which the exporter supports diff export. */
    public static ExportOptions supportsDiffExport(AccessControlAction... actions) {
        return new ExportOptions().supportsDiffActionsOnExport(actions);
    }

    /** Sets whether only access controls that are out of sync are exported. */
    public ExportOptions onlyOutOfSync(boolean onlyOutOfSync) {
        this.onlyOutOfSync = onlyOutOfSync;
        return this;
    }

    /** Sets the access control actions for which the exporter supports diff export. */
    public ExportOptions supportsDiffActionsOnExport(AccessControlAction... actions) {
        this.supportsDiffActionsOnExport = List.of(actions);
        return this;
    }

    /** Whether only access controls that are out of sync are exported. */
    public boolean isOnlyOutOfSync() {
        return onlyOutOfSync;
    }

    /** The actions for which diff export is supported; empty when none. */
    public List<AccessControlAction> getSupportsDiffActionsOnExport() {
        return new ArrayList<>(supportsDiffActionsOnExport);
    }
}
