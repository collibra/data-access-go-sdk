package com.collibra.dataaccess.sdk.services;

/** Options for {@link DataObjectClient#getDataObjectIdByName}. */
public final class DataObjectByExternalIdOptions {
    private boolean includeDataSource;

    /** Creates options with the defaults. */
    public DataObjectByExternalIdOptions() {}

    /**
     * Makes the lookup include the data source of the data object.
     *
     * @return this
     */
    public DataObjectByExternalIdOptions includeDataSource() {
        this.includeDataSource = true;
        return this;
    }

    /** Whether the data source is included. */
    public boolean isIncludeDataSource() {
        return includeDataSource;
    }
}
