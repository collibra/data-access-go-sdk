package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Boolean;
import java.lang.Double;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * A statement the source system ran, as recorded by the data usage harvester.
 * References to local entities are null when the entity is not known here, e.g. not synced yet.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class QueryHistoryStatement implements QueryHistoryStatementResult {
  /**
   * The harvester's id of the statement.
   */
  private String id;

  /**
   * The source system's own id for the statement, when it reported one.
   */
  private String externalId;

  /**
   * The id of the system asset the statement was harvested from.
   */
  private String systemAssetId;

  /**
   * The data source the statement ran in, resolved from the system asset it was harvested from.
   */
  private DataSource dataSource;

  /**
   * The statement text. Null or normalised depending on the detail level the harvest ran at. It may mention objects the viewer cannot see.
   */
  private String query;

  /**
   * Whether the statement succeeded, when the source system said.
   */
  private Boolean success;

  /**
   * When the statement started.
   */
  private Instant startTime;

  /**
   * When the statement ended.
   */
  private Instant endTime;

  /**
   * How many bytes the statement scanned.
   */
  private Integer bytesScanned;

  /**
   * How many rows the statement returned.
   */
  private Integer rowsReturned;

  /**
   * The credits the statement consumed, in the source system's unit.
   */
  private Double credits;

  /**
   * How many times the statement ran. Deliveries of the same statement are folded together.
   */
  private int executions;

  /**
   * The role the statement ran under, as the source system names it.
   */
  private String role;

  /**
   * The account that ran the statement, exactly as the source system names it.
   */
  private String accountName;

  /**
   * The account that ran the statement. Null when no account carries accountName in the statement's data source.
   */
  private Account executorAccount;

  /**
   * The user holding the executing account. Null when the account is unknown or held by no user.
   */
  private User executor;

  /**
   * The objects the statement accessed that have a data object here, one row per object and action. Not filtered by the viewer's permissions.
   */
  private QueryHistoryDataObjectConnectionResult dataObjects;

  /**
   * Whether the statement accessed an object that has no data object here, e.g. not synced yet. Null when that could not be determined, because only the first objects of a statement that accessed very many are checked.
   */
  private Boolean hasUnresolvedObjects;

  public QueryHistoryStatement() {
  }

  public QueryHistoryStatement(String id, String externalId, String systemAssetId,
      DataSource dataSource, String query, Boolean success, Instant startTime, Instant endTime,
      Integer bytesScanned, Integer rowsReturned, Double credits, int executions, String role,
      String accountName, Account executorAccount, User executor,
      QueryHistoryDataObjectConnectionResult dataObjects, Boolean hasUnresolvedObjects) {
    this.id = id;
    this.externalId = externalId;
    this.systemAssetId = systemAssetId;
    this.dataSource = dataSource;
    this.query = query;
    this.success = success;
    this.startTime = startTime;
    this.endTime = endTime;
    this.bytesScanned = bytesScanned;
    this.rowsReturned = rowsReturned;
    this.credits = credits;
    this.executions = executions;
    this.role = role;
    this.accountName = accountName;
    this.executorAccount = executorAccount;
    this.executor = executor;
    this.dataObjects = dataObjects;
    this.hasUnresolvedObjects = hasUnresolvedObjects;
  }

  /**
   * The harvester's id of the statement.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The source system's own id for the statement, when it reported one.
   */
  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  /**
   * The id of the system asset the statement was harvested from.
   */
  public String getSystemAssetId() {
    return systemAssetId;
  }

  public void setSystemAssetId(String systemAssetId) {
    this.systemAssetId = systemAssetId;
  }

  /**
   * The data source the statement ran in, resolved from the system asset it was harvested from.
   */
  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * The statement text. Null or normalised depending on the detail level the harvest ran at. It may mention objects the viewer cannot see.
   */
  public String getQuery() {
    return query;
  }

  public void setQuery(String query) {
    this.query = query;
  }

  /**
   * Whether the statement succeeded, when the source system said.
   */
  public Boolean getSuccess() {
    return success;
  }

  public void setSuccess(Boolean success) {
    this.success = success;
  }

  /**
   * When the statement started.
   */
  public Instant getStartTime() {
    return startTime;
  }

  public void setStartTime(Instant startTime) {
    this.startTime = startTime;
  }

  /**
   * When the statement ended.
   */
  public Instant getEndTime() {
    return endTime;
  }

  public void setEndTime(Instant endTime) {
    this.endTime = endTime;
  }

  /**
   * How many bytes the statement scanned.
   */
  public Integer getBytesScanned() {
    return bytesScanned;
  }

  public void setBytesScanned(Integer bytesScanned) {
    this.bytesScanned = bytesScanned;
  }

  /**
   * How many rows the statement returned.
   */
  public Integer getRowsReturned() {
    return rowsReturned;
  }

  public void setRowsReturned(Integer rowsReturned) {
    this.rowsReturned = rowsReturned;
  }

  /**
   * The credits the statement consumed, in the source system's unit.
   */
  public Double getCredits() {
    return credits;
  }

  public void setCredits(Double credits) {
    this.credits = credits;
  }

  /**
   * How many times the statement ran. Deliveries of the same statement are folded together.
   */
  public int getExecutions() {
    return executions;
  }

  public void setExecutions(int executions) {
    this.executions = executions;
  }

  /**
   * The role the statement ran under, as the source system names it.
   */
  public String getRole() {
    return role;
  }

  public void setRole(String role) {
    this.role = role;
  }

  /**
   * The account that ran the statement, exactly as the source system names it.
   */
  public String getAccountName() {
    return accountName;
  }

  public void setAccountName(String accountName) {
    this.accountName = accountName;
  }

  /**
   * The account that ran the statement. Null when no account carries accountName in the statement's data source.
   */
  public Account getExecutorAccount() {
    return executorAccount;
  }

  public void setExecutorAccount(Account executorAccount) {
    this.executorAccount = executorAccount;
  }

  /**
   * The user holding the executing account. Null when the account is unknown or held by no user.
   */
  public User getExecutor() {
    return executor;
  }

  public void setExecutor(User executor) {
    this.executor = executor;
  }

  /**
   * The objects the statement accessed that have a data object here, one row per object and action. Not filtered by the viewer's permissions.
   */
  public QueryHistoryDataObjectConnectionResult getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(QueryHistoryDataObjectConnectionResult dataObjects) {
    this.dataObjects = dataObjects;
  }

  /**
   * Whether the statement accessed an object that has no data object here, e.g. not synced yet. Null when that could not be determined, because only the first objects of a statement that accessed very many are checked.
   */
  public Boolean getHasUnresolvedObjects() {
    return hasUnresolvedObjects;
  }

  public void setHasUnresolvedObjects(Boolean hasUnresolvedObjects) {
    this.hasUnresolvedObjects = hasUnresolvedObjects;
  }

  @Override
  public String toString() {
    return "QueryHistoryStatement{id='" + id + "', externalId='" + externalId + "', systemAssetId='" + systemAssetId + "', dataSource='" + dataSource + "', query='" + query + "', success='" + success + "', startTime='" + startTime + "', endTime='" + endTime + "', bytesScanned='" + bytesScanned + "', rowsReturned='" + rowsReturned + "', credits='" + credits + "', executions='" + executions + "', role='" + role + "', accountName='" + accountName + "', executorAccount='" + executorAccount + "', executor='" + executor + "', dataObjects='" + dataObjects + "', hasUnresolvedObjects='" + hasUnresolvedObjects + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryStatement that = (QueryHistoryStatement) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(externalId, that.externalId) &&
        Objects.equals(systemAssetId, that.systemAssetId) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(query, that.query) &&
        Objects.equals(success, that.success) &&
        Objects.equals(startTime, that.startTime) &&
        Objects.equals(endTime, that.endTime) &&
        Objects.equals(bytesScanned, that.bytesScanned) &&
        Objects.equals(rowsReturned, that.rowsReturned) &&
        Objects.equals(credits, that.credits) &&
        executions == that.executions &&
        Objects.equals(role, that.role) &&
        Objects.equals(accountName, that.accountName) &&
        Objects.equals(executorAccount, that.executorAccount) &&
        Objects.equals(executor, that.executor) &&
        Objects.equals(dataObjects, that.dataObjects) &&
        Objects.equals(hasUnresolvedObjects, that.hasUnresolvedObjects);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, externalId, systemAssetId, dataSource, query, success, startTime, endTime, bytesScanned, rowsReturned, credits, executions, role, accountName, executorAccount, executor, dataObjects, hasUnresolvedObjects);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The harvester's id of the statement.
     */
    private String id;

    /**
     * The source system's own id for the statement, when it reported one.
     */
    private String externalId;

    /**
     * The id of the system asset the statement was harvested from.
     */
    private String systemAssetId;

    /**
     * The data source the statement ran in, resolved from the system asset it was harvested from.
     */
    private DataSource dataSource;

    /**
     * The statement text. Null or normalised depending on the detail level the harvest ran at. It may mention objects the viewer cannot see.
     */
    private String query;

    /**
     * Whether the statement succeeded, when the source system said.
     */
    private Boolean success;

    /**
     * When the statement started.
     */
    private Instant startTime;

    /**
     * When the statement ended.
     */
    private Instant endTime;

    /**
     * How many bytes the statement scanned.
     */
    private Integer bytesScanned;

    /**
     * How many rows the statement returned.
     */
    private Integer rowsReturned;

    /**
     * The credits the statement consumed, in the source system's unit.
     */
    private Double credits;

    /**
     * How many times the statement ran. Deliveries of the same statement are folded together.
     */
    private int executions;

    /**
     * The role the statement ran under, as the source system names it.
     */
    private String role;

    /**
     * The account that ran the statement, exactly as the source system names it.
     */
    private String accountName;

    /**
     * The account that ran the statement. Null when no account carries accountName in the statement's data source.
     */
    private Account executorAccount;

    /**
     * The user holding the executing account. Null when the account is unknown or held by no user.
     */
    private User executor;

    /**
     * The objects the statement accessed that have a data object here, one row per object and action. Not filtered by the viewer's permissions.
     */
    private QueryHistoryDataObjectConnectionResult dataObjects;

    /**
     * Whether the statement accessed an object that has no data object here, e.g. not synced yet. Null when that could not be determined, because only the first objects of a statement that accessed very many are checked.
     */
    private Boolean hasUnresolvedObjects;

    public QueryHistoryStatement build() {
      QueryHistoryStatement result = new QueryHistoryStatement();
      result.id = this.id;
      result.externalId = this.externalId;
      result.systemAssetId = this.systemAssetId;
      result.dataSource = this.dataSource;
      result.query = this.query;
      result.success = this.success;
      result.startTime = this.startTime;
      result.endTime = this.endTime;
      result.bytesScanned = this.bytesScanned;
      result.rowsReturned = this.rowsReturned;
      result.credits = this.credits;
      result.executions = this.executions;
      result.role = this.role;
      result.accountName = this.accountName;
      result.executorAccount = this.executorAccount;
      result.executor = this.executor;
      result.dataObjects = this.dataObjects;
      result.hasUnresolvedObjects = this.hasUnresolvedObjects;
      return result;
    }

    /**
     * The harvester's id of the statement.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The source system's own id for the statement, when it reported one.
     */
    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    /**
     * The id of the system asset the statement was harvested from.
     */
    public Builder systemAssetId(String systemAssetId) {
      this.systemAssetId = systemAssetId;
      return this;
    }

    /**
     * The data source the statement ran in, resolved from the system asset it was harvested from.
     */
    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The statement text. Null or normalised depending on the detail level the harvest ran at. It may mention objects the viewer cannot see.
     */
    public Builder query(String query) {
      this.query = query;
      return this;
    }

    /**
     * Whether the statement succeeded, when the source system said.
     */
    public Builder success(Boolean success) {
      this.success = success;
      return this;
    }

    /**
     * When the statement started.
     */
    public Builder startTime(Instant startTime) {
      this.startTime = startTime;
      return this;
    }

    /**
     * When the statement ended.
     */
    public Builder endTime(Instant endTime) {
      this.endTime = endTime;
      return this;
    }

    /**
     * How many bytes the statement scanned.
     */
    public Builder bytesScanned(Integer bytesScanned) {
      this.bytesScanned = bytesScanned;
      return this;
    }

    /**
     * How many rows the statement returned.
     */
    public Builder rowsReturned(Integer rowsReturned) {
      this.rowsReturned = rowsReturned;
      return this;
    }

    /**
     * The credits the statement consumed, in the source system's unit.
     */
    public Builder credits(Double credits) {
      this.credits = credits;
      return this;
    }

    /**
     * How many times the statement ran. Deliveries of the same statement are folded together.
     */
    public Builder executions(int executions) {
      this.executions = executions;
      return this;
    }

    /**
     * The role the statement ran under, as the source system names it.
     */
    public Builder role(String role) {
      this.role = role;
      return this;
    }

    /**
     * The account that ran the statement, exactly as the source system names it.
     */
    public Builder accountName(String accountName) {
      this.accountName = accountName;
      return this;
    }

    /**
     * The account that ran the statement. Null when no account carries accountName in the statement's data source.
     */
    public Builder executorAccount(Account executorAccount) {
      this.executorAccount = executorAccount;
      return this;
    }

    /**
     * The user holding the executing account. Null when the account is unknown or held by no user.
     */
    public Builder executor(User executor) {
      this.executor = executor;
      return this;
    }

    /**
     * The objects the statement accessed that have a data object here, one row per object and action. Not filtered by the viewer's permissions.
     */
    public Builder dataObjects(QueryHistoryDataObjectConnectionResult dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }

    /**
     * Whether the statement accessed an object that has no data object here, e.g. not synced yet. Null when that could not be determined, because only the first objects of a statement that accessed very many are checked.
     */
    public Builder hasUnresolvedObjects(Boolean hasUnresolvedObjects) {
      this.hasUnresolvedObjects = hasUnresolvedObjects;
      return this;
    }
  }
}
