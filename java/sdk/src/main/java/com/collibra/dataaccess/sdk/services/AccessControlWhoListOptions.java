package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.collibra.dataaccess.sdk.types.AccessControlWhoOrderByInput;

/** Options for {@link AccessControlClient#getAccessControlWhoList}. */
public final class AccessControlWhoListOptions {
    private final List<AccessControlWhoOrderByInput> order;

    private AccessControlWhoListOptions(Builder builder) {
        this.order = List.copyOf(builder.order);
    }

    /** Creates a builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** The requested ordering; empty for the server default. */
    public List<AccessControlWhoOrderByInput> getOrder() {
        return order;
    }

    /** Builds {@link AccessControlWhoListOptions}. */
    public static final class Builder {
        private final List<AccessControlWhoOrderByInput> order = new ArrayList<>();

        private Builder() {}

        /** Appends orderings to the ones already specified. */
        public Builder order(AccessControlWhoOrderByInput... input) {
            order.addAll(Arrays.asList(input));
            return this;
        }

        /** Builds the options. */
        public AccessControlWhoListOptions build() {
            return new AccessControlWhoListOptions(this);
        }
    }
}
