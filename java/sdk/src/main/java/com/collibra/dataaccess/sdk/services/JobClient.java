package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.stream.Stream;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.DataAccessException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.Pagination;
import com.collibra.dataaccess.sdk.types.EndOfTargetsSync;
import com.collibra.dataaccess.sdk.types.EndOfTargetsSyncInput;
import com.collibra.dataaccess.sdk.types.EndOfTargetsSyncResult;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.Job;
import com.collibra.dataaccess.sdk.types.JobConnection;
import com.collibra.dataaccess.sdk.types.JobConnectionResult;
import com.collibra.dataaccess.sdk.types.JobInput;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PageInfo;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;
import com.collibra.dataaccess.sdk.types.Subtask;
import com.collibra.dataaccess.sdk.types.SubtaskInput;
import com.collibra.dataaccess.sdk.types.Task;
import com.collibra.dataaccess.sdk.types.TaskConnection;
import com.collibra.dataaccess.sdk.types.TaskEventInput;
import com.collibra.dataaccess.sdk.types.ValidationReport;
import com.collibra.dataaccess.sdk.types.ValidationReportInput;
import com.collibra.dataaccess.sdk.types.ValidationReportResult;

/** Operations on jobs, tasks and subtasks. */
public class JobClient {
    private static final int MAX_PAGE_SIZE = 25;
    private static final String NOT_FOUND_TYPE = "NotFoundError";

    private final GraphQlClient client;

    /** Creates the client. */
    public JobClient(GraphQlClient client) {
        this.client = client;
    }

    /** Returns a job by its ID. */
    public Job getJob(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        return required(client.execute("GetJob", variables).get("job", Job.class));
    }

    /** Streams all jobs. */
    public Stream<Job> listJobs() {
        return listJobs(new JobListOptions());
    }

    /**
     * Streams the jobs matching the options. Pages are loaded lazily; errors surface from the
     * stream's terminal operation.
     */
    public Stream<Job> listJobs(JobListOptions options) {
        JobListOptions effective = options == null ? new JobListOptions() : options;
        return Pagination.<Job, com.collibra.dataaccess.sdk.types.JobEdge>stream(
                cursor -> {
                    var variables = new HashMap<String, Object>();
                    variables.put("filter", effective.getFilter());
                    variables.put("after", cursor);
                    variables.put("limit", MAX_PAGE_SIZE);
                    var response = client.execute("ListJobs", variables);
                    return switch (response.get("jobs", JobConnectionResult.class)) {
                        case JobConnection page -> new Pagination.Page<>(hasNext(page.getPageInfo()), page.getEdges());
                        case PermissionDeniedError e -> throw new PermissionDeniedException("listJobs", e.getMessage());
                        case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
                        case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
                        case null -> throw new UnexpectedResponseException(null);
                        case Object other -> throw new UnexpectedResponseException(other);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /** Returns a task by its job ID and task type. */
    public Task getTask(String jobId, String taskType) {
        var variables = new HashMap<String, Object>();
        variables.put("jobId", jobId);
        variables.put("taskType", taskType);
        return required(client.execute("GetTask", variables).get("jobTask", Task.class));
    }

    /**
     * Streams the tasks of a job. Pages are loaded lazily; errors surface from the stream's terminal
     * operation.
     */
    public Stream<Task> listTasksOfJob(String jobId) {
        return Pagination.<Task, com.collibra.dataaccess.sdk.types.TaskEdge>stream(
                cursor -> {
                    var variables = new HashMap<String, Object>();
                    variables.put("jobId", jobId);
                    variables.put("after", cursor);
                    variables.put("limit", MAX_PAGE_SIZE);
                    var response = client.execute("ListTasksOfJob", variables);
                    var job = response.get("job", Job.class);
                    return switch (job == null ? null : job.getTasks()) {
                        case TaskConnection page -> new Pagination.Page<>(hasNext(page.getPageInfo()), page.getEdges());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("listTasksOfJob", e.getMessage());
                        case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
                        case NotFoundError e -> throw new NotFoundException(jobId, NOT_FOUND_TYPE, e.getMessage());
                        case null -> throw new UnexpectedResponseException(null);
                        case Object other -> throw new UnexpectedResponseException(other);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /** Returns a subtask by its job ID, task type and subtask ID. */
    public Subtask getSubtaskOfTask(String jobId, String taskType, String subtaskId) {
        var variables = new HashMap<String, Object>();
        variables.put("jobId", jobId);
        variables.put("taskType", taskType);
        variables.put("subtaskId", subtaskId);
        return required(client.execute("GetSubtaskOfTask", variables).get("jobSubtask", Subtask.class));
    }

    /** Creates a new job. */
    public Job createJob(JobInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        return required(client.execute("CreateJob", variables).get("createJob", Job.class));
    }

    /** Updates an existing job. */
    public Job updateJob(String id, JobInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        variables.put("input", input);
        return required(client.execute("UpdateJob", variables).get("updateJob", Job.class));
    }

    /** Adds a task event and returns the updated task. */
    public Task addTaskEvent(TaskEventInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        return required(client.execute("AddTaskEvent", variables).get("addTaskEvent", Task.class));
    }

    /**
     * Adds a validation report to a job.
     *
     * @return the stored report
     * @throws ClientException when the server sends no response
     * @throws PermissionDeniedException when the caller may not add the report
     * @throws InvalidInputException when the server rejects the report
     * @throws NotFoundException when the job does not exist
     */
    public ValidationReport addValidationReport(ValidationReportInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        var response = client.execute("AddValidationReport", variables);
        return switch (response.get("addValidationReport", ValidationReportResult.class)) {
            case null -> throw new ClientException("no response from addValidationReport");
            case ValidationReport report -> report;
            case PermissionDeniedError e -> throw new PermissionDeniedException("addValidationReport", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case NotFoundError e -> throw new NotFoundException(input.getJobId(), NOT_FOUND_TYPE, e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /** Adds a subtask event and returns the updated subtask. */
    public Subtask addSubtaskEvent(SubtaskInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        return required(client.execute("AddSubtaskEvent", variables).get("addSubtaskEvent", Subtask.class));
    }

    /**
     * Signals the end of targets sync.
     *
     * @throws ClientException when the server sends no response
     * @throws DataAccessException when the server reports that the sync failed
     */
    public void endOfTargetsSync(EndOfTargetsSyncInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        var response = client.execute("EndOfTargetsSync", variables);
        switch (response.get("endOfTargetsSync", EndOfTargetsSyncResult.class)) {
            case EndOfTargetsSync sync -> {
                if (!Boolean.TRUE.equals(sync.getSuccess())) {
                    throw new DataAccessException("end of targets sync failed");
                }
            }
            case PermissionDeniedError e -> throw new PermissionDeniedException("endOfTargetsSync", e.getMessage());
            case null -> throw new ClientException("no response from endOfTargetsSync");
            case Object other -> throw new UnexpectedResponseException(other);
        }
    }

    private static boolean hasNext(PageInfo pageInfo) {
        return pageInfo != null && Boolean.TRUE.equals(pageInfo.getHasNextPage());
    }

    private static <T> T required(T value) {
        if (value == null) {
            throw new UnexpectedResponseException(null);
        }
        return value;
    }
}
