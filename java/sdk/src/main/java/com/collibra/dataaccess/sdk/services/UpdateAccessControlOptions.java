package com.collibra.dataaccess.sdk.services;

/** Options for {@link AccessControlClient#updateAccessControl} and {@code deleteAccessControl}. */
public final class UpdateAccessControlOptions {
    private final boolean overrideLocks;

    private UpdateAccessControlOptions(Builder builder) {
        this.overrideLocks = builder.overrideLocks;
    }

    /** Creates a builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** Shortcut for options that override the locks of the access control. */
    public static UpdateAccessControlOptions withOverrideLocks() {
        return builder().overrideLocks().build();
    }

    /** Whether locks on the access control are overridden. */
    public boolean isOverrideLocks() {
        return overrideLocks;
    }

    /** Builds {@link UpdateAccessControlOptions}. */
    public static final class Builder {
        private boolean overrideLocks;

        private Builder() {}

        /** Overrides the locks of the access control. */
        public Builder overrideLocks() {
            this.overrideLocks = true;
            return this;
        }

        /** Builds the options. */
        public UpdateAccessControlOptions build() {
            return new UpdateAccessControlOptions(this);
        }
    }
}
