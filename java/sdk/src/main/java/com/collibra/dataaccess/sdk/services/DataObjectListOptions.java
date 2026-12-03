package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.collibra.dataaccess.sdk.types.DataObjectFilterInput;
import com.collibra.dataaccess.sdk.types.DataObjectOrderByInput;

/** Options for {@link DataObjectClient#listDataObjects(DataObjectListOptions)}. */
public final class DataObjectListOptions {
    private final List<DataObjectOrderByInput> order = new ArrayList<>();
    private DataObjectFilterInput filter;

    /** Creates options with no order or filter. */
    public DataObjectListOptions() {}

    /**
     * Adds to the order of the returned data objects. Can be called more than once; the orderings
     * accumulate.
     *
     * @return this
     */
    public DataObjectListOptions order(DataObjectOrderByInput... input) {
        Collections.addAll(order, input);
        return this;
    }

    /**
     * Sets the filter of the returned data objects.
     *
     * @param input the filter, or {@code null} for none
     * @return this
     */
    public DataObjectListOptions filter(DataObjectFilterInput input) {
        this.filter = input;
        return this;
    }

    /** The accumulated order, possibly empty. */
    public List<DataObjectOrderByInput> getOrder() {
        return List.copyOf(order);
    }

    /** The filter, or {@code null}. */
    public DataObjectFilterInput getFilter() {
        return filter;
    }
}
