package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.collibra.dataaccess.sdk.types.AccessFilterInput;
import com.collibra.dataaccess.sdk.types.DataAccessReturnItemOrderByInput;

/** Options for {@link DataObjectClient#getDataObjectAccessList}. */
public final class DataObjectAccessListOptions {
    private final List<DataAccessReturnItemOrderByInput> order = new ArrayList<>();
    private AccessFilterInput filter;

    /** Creates options with no order or filter. */
    public DataObjectAccessListOptions() {}

    /**
     * Adds to the order of the returned items. Can be called more than once; the orderings
     * accumulate.
     *
     * @return this
     */
    public DataObjectAccessListOptions order(DataAccessReturnItemOrderByInput... input) {
        Collections.addAll(order, input);
        return this;
    }

    /**
     * Sets the filter applied to the access list.
     *
     * @param input the filter, or {@code null} for none
     * @return this
     */
    public DataObjectAccessListOptions filter(AccessFilterInput input) {
        this.filter = input;
        return this;
    }

    /** The accumulated order, possibly empty. */
    public List<DataAccessReturnItemOrderByInput> getOrder() {
        return List.copyOf(order);
    }

    /** The filter, or {@code null}. */
    public AccessFilterInput getFilter() {
        return filter;
    }
}
