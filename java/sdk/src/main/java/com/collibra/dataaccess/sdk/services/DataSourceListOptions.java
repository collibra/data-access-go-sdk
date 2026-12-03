package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.collibra.dataaccess.sdk.internal.Json;
import com.collibra.dataaccess.sdk.types.DataSourceFilterInput;
import com.collibra.dataaccess.sdk.types.DataSourceOrderByInput;

/** Options for {@link DataSourceClient#listDataSources(DataSourceListOptions)}. */
public final class DataSourceListOptions {
    private final List<DataSourceOrderByInput> order = new ArrayList<>();
    private DataSourceFilterInput filter;
    private String search;

    /** Creates options with no order, filter or search. */
    public DataSourceListOptions() {}

    /**
     * Adds to the order of the returned data sources. Can be called more than once; the orderings
     * accumulate.
     *
     * @return this
     */
    public DataSourceListOptions order(DataSourceOrderByInput... input) {
        Collections.addAll(order, input);
        return this;
    }

    /**
     * Sets the filter of the returned data sources.
     *
     * @param input the filter, or {@code null} for none
     * @return this
     */
    public DataSourceListOptions filter(DataSourceFilterInput input) {
        this.filter = input;
        return this;
    }

    /**
     * Sets the search query of the returned data sources. The search is a case-insensitive 'contains'
     * and takes precedence over the search set through {@link #filter(DataSourceFilterInput)}.
     *
     * @param input the search text, or {@code null} for none
     * @return this
     */
    public DataSourceListOptions search(String input) {
        this.search = input;
        return this;
    }

    /** The accumulated order, possibly empty. */
    public List<DataSourceOrderByInput> getOrder() {
        return List.copyOf(order);
    }

    /** The filter as set through {@link #filter(DataSourceFilterInput)}, or {@code null}. */
    public DataSourceFilterInput getFilter() {
        return filter;
    }

    /** The search as set through {@link #search(String)}, or {@code null}. */
    public String getSearch() {
        return search;
    }

    /**
     * The filter to send to the server, with the search option folded into it. The filter provided
     * through {@link #filter(DataSourceFilterInput)} is copied so it is not modified.
     *
     * @return the filter, or {@code null} when there is neither a filter nor a search
     */
    public DataSourceFilterInput listFilter() {
        if (search == null) {
            return filter;
        }
        // Copied through JSON so that a field added to or removed from the schema needs no change here.
        var merged = filter == null
                ? new DataSourceFilterInput()
                : Json.MAPPER.convertValue(filter, DataSourceFilterInput.class);
        merged.setSearch(search);
        return merged;
    }
}
