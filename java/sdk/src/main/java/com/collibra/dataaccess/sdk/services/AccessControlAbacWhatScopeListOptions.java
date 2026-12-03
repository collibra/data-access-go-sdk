package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.collibra.dataaccess.sdk.types.AccessWhatOrderByInput;

/** Options for {@link AccessControlClient#getAccessControlAbacWhatScope}. */
public final class AccessControlAbacWhatScopeListOptions {
    private final List<AccessWhatOrderByInput> order;
    private final String search;

    private AccessControlAbacWhatScopeListOptions(Builder builder) {
        this.order = List.copyOf(builder.order);
        this.search = builder.search;
    }

    /** Creates a builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** The requested ordering; empty for the server default. */
    public List<AccessWhatOrderByInput> getOrder() {
        return order;
    }

    /** The search term, or {@code null} for none. */
    public String getSearch() {
        return search;
    }

    /** Builds {@link AccessControlAbacWhatScopeListOptions}. */
    public static final class Builder {
        private final List<AccessWhatOrderByInput> order = new ArrayList<>();
        private String search;

        private Builder() {}

        /** Appends orderings to the ones already specified. */
        public Builder order(AccessWhatOrderByInput... input) {
            order.addAll(Arrays.asList(input));
            return this;
        }

        /** Sets the search term. */
        public Builder search(String input) {
            this.search = input;
            return this;
        }

        /** Builds the options. */
        public AccessControlAbacWhatScopeListOptions build() {
            return new AccessControlAbacWhatScopeListOptions(this);
        }
    }
}
