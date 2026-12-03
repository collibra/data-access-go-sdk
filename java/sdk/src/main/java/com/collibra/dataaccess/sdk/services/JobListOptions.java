package com.collibra.dataaccess.sdk.services;

import com.collibra.dataaccess.sdk.types.JobsFilter;

/** Options of {@link JobClient#listJobs(JobListOptions)}. */
public final class JobListOptions {
    private JobsFilter filter;

    /** Creates options with no filter. */
    public JobListOptions() {}

    /** Creates options that only list jobs matching the given filter. */
    public static JobListOptions withFilter(JobsFilter filter) {
        return new JobListOptions().filter(filter);
    }

    /** Sets the filter for the job list. */
    public JobListOptions filter(JobsFilter filter) {
        this.filter = filter;
        return this;
    }

    /** The filter, or {@code null} when jobs are not filtered. */
    public JobsFilter getFilter() {
        return filter;
    }
}
