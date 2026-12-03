package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Metrics describe one atomically activated snapshot. Every field of a single response is served
 * from that same snapshot, and the three timestamps below say how current it is.
 *
 * Two rules run through every metric here. Reach — who can get to what — is current, while usage is
 * bounded by the window between usageFrom and usageTo. And "used" means reachable *and* touched: an
 * account must have queried the object and a live grant must currently reach it, so usage alone never
 * counts towards any number below.
 */
@Generated
public class MetricsResult {
  /**
   * When the snapshot was computed. Usage ingested after this is not reflected until the next one.
   */
  private Instant computedAt;

  /**
   * The usage window the numbers cover, as a half-open interval: usage on or after usageFrom and
   * strictly before usageTo. Usage newer than usageTo may already be ingested without being
   * reflected here, which is what makes this distinct from computedAt. Null until a recompute has
   * run. Both are day boundaries in UTC, because usage is recorded per day.
   */
  private Instant usageFrom;

  private Instant usageTo;

  /**
   * Access controls in total, and how many had something used through them in the window. Also known as Grants in Use: active over total is the share of access controls someone used.
   */
  private InactiveAndTotalResult numberUnusedAndTotalAccessControls;

  /**
   * Data objects in total, and how many were used in the window.
   */
  private InactiveAndTotalResult numberUnreadAndTotalDataObjects;

  /**
   * Users who can reach at least one object, and how many of them used something in the window.
   * The total deliberately excludes users with no access at all: they cannot be idle in any
   * interesting sense, and counting them would make this track headcount rather than behaviour.
   * Also known as Active Users: active over total is the share of users with access who used it.
   */
  private InactiveAndTotalResult numberInactiveAndTotalUsersWithAccess;

  /**
   * All users, and how many of them can reach at least one object. Note that active means "has
   * access" here rather than "used something", unlike the three widgets above.
   */
  private InactiveAndTotalResult numberUsersWithAccess;

  /**
   * Data in Use. Usable objects that carry a grant, and how many of those were used in the
   * window -- narrower than numberUnreadAndTotalDataObjects, which also counts usable objects
   * nobody was ever granted.
   */
  private InactiveAndTotalResult numberUnreadAndGrantedDataObjects;

  /**
   * Access Utilization. Granted (user, object) pairs, and how many were used in the window. Total
   * minus active is the idle-pair volume.
   */
  private InactiveAndTotalResult numberUnusedAndTotalGrantedPairs;

  /**
   * Average Access per User: granted pairs over users with access. Null when nobody has access.
   */
  private Double averageAccessPerUser;

  /**
   * Per object: the size of its audience and how much of that audience is real.
   */
  private DataObjectInsightsResultConnectionResult dataObjectInsights;

  private List<QueryDistribution> dataObjectQueryDistribution;

  /**
   * Per user: how much they can reach, and how much of it they touch.
   */
  private UserInsightsResultConnectionResult userInsights;

  private List<QueryDistribution> userQueryDistribution;

  /**
   * Per access control: how much of what it grants goes unexercised, on both of its axes.
   */
  private AccessControlInsightsResultConnectionResult accessControlInsights;

  private List<QueryDistribution> accessControlQueryDistribution;

  /**
   * The widgets above on earlier days. Not read from this snapshot.
   */
  private MetricsHistoryResult history;

  public MetricsResult() {
  }

  public MetricsResult(Instant computedAt, Instant usageFrom, Instant usageTo,
      InactiveAndTotalResult numberUnusedAndTotalAccessControls,
      InactiveAndTotalResult numberUnreadAndTotalDataObjects,
      InactiveAndTotalResult numberInactiveAndTotalUsersWithAccess,
      InactiveAndTotalResult numberUsersWithAccess,
      InactiveAndTotalResult numberUnreadAndGrantedDataObjects,
      InactiveAndTotalResult numberUnusedAndTotalGrantedPairs, Double averageAccessPerUser,
      DataObjectInsightsResultConnectionResult dataObjectInsights,
      List<QueryDistribution> dataObjectQueryDistribution,
      UserInsightsResultConnectionResult userInsights,
      List<QueryDistribution> userQueryDistribution,
      AccessControlInsightsResultConnectionResult accessControlInsights,
      List<QueryDistribution> accessControlQueryDistribution, MetricsHistoryResult history) {
    this.computedAt = computedAt;
    this.usageFrom = usageFrom;
    this.usageTo = usageTo;
    this.numberUnusedAndTotalAccessControls = numberUnusedAndTotalAccessControls;
    this.numberUnreadAndTotalDataObjects = numberUnreadAndTotalDataObjects;
    this.numberInactiveAndTotalUsersWithAccess = numberInactiveAndTotalUsersWithAccess;
    this.numberUsersWithAccess = numberUsersWithAccess;
    this.numberUnreadAndGrantedDataObjects = numberUnreadAndGrantedDataObjects;
    this.numberUnusedAndTotalGrantedPairs = numberUnusedAndTotalGrantedPairs;
    this.averageAccessPerUser = averageAccessPerUser;
    this.dataObjectInsights = dataObjectInsights;
    this.dataObjectQueryDistribution = dataObjectQueryDistribution;
    this.userInsights = userInsights;
    this.userQueryDistribution = userQueryDistribution;
    this.accessControlInsights = accessControlInsights;
    this.accessControlQueryDistribution = accessControlQueryDistribution;
    this.history = history;
  }

  /**
   * When the snapshot was computed. Usage ingested after this is not reflected until the next one.
   */
  public Instant getComputedAt() {
    return computedAt;
  }

  public void setComputedAt(Instant computedAt) {
    this.computedAt = computedAt;
  }

  /**
   * The usage window the numbers cover, as a half-open interval: usage on or after usageFrom and
   * strictly before usageTo. Usage newer than usageTo may already be ingested without being
   * reflected here, which is what makes this distinct from computedAt. Null until a recompute has
   * run. Both are day boundaries in UTC, because usage is recorded per day.
   */
  public Instant getUsageFrom() {
    return usageFrom;
  }

  public void setUsageFrom(Instant usageFrom) {
    this.usageFrom = usageFrom;
  }

  public Instant getUsageTo() {
    return usageTo;
  }

  public void setUsageTo(Instant usageTo) {
    this.usageTo = usageTo;
  }

  /**
   * Access controls in total, and how many had something used through them in the window. Also known as Grants in Use: active over total is the share of access controls someone used.
   */
  public InactiveAndTotalResult getNumberUnusedAndTotalAccessControls() {
    return numberUnusedAndTotalAccessControls;
  }

  public void setNumberUnusedAndTotalAccessControls(
      InactiveAndTotalResult numberUnusedAndTotalAccessControls) {
    this.numberUnusedAndTotalAccessControls = numberUnusedAndTotalAccessControls;
  }

  /**
   * Data objects in total, and how many were used in the window.
   */
  public InactiveAndTotalResult getNumberUnreadAndTotalDataObjects() {
    return numberUnreadAndTotalDataObjects;
  }

  public void setNumberUnreadAndTotalDataObjects(
      InactiveAndTotalResult numberUnreadAndTotalDataObjects) {
    this.numberUnreadAndTotalDataObjects = numberUnreadAndTotalDataObjects;
  }

  /**
   * Users who can reach at least one object, and how many of them used something in the window.
   * The total deliberately excludes users with no access at all: they cannot be idle in any
   * interesting sense, and counting them would make this track headcount rather than behaviour.
   * Also known as Active Users: active over total is the share of users with access who used it.
   */
  public InactiveAndTotalResult getNumberInactiveAndTotalUsersWithAccess() {
    return numberInactiveAndTotalUsersWithAccess;
  }

  public void setNumberInactiveAndTotalUsersWithAccess(
      InactiveAndTotalResult numberInactiveAndTotalUsersWithAccess) {
    this.numberInactiveAndTotalUsersWithAccess = numberInactiveAndTotalUsersWithAccess;
  }

  /**
   * All users, and how many of them can reach at least one object. Note that active means "has
   * access" here rather than "used something", unlike the three widgets above.
   */
  public InactiveAndTotalResult getNumberUsersWithAccess() {
    return numberUsersWithAccess;
  }

  public void setNumberUsersWithAccess(InactiveAndTotalResult numberUsersWithAccess) {
    this.numberUsersWithAccess = numberUsersWithAccess;
  }

  /**
   * Data in Use. Usable objects that carry a grant, and how many of those were used in the
   * window -- narrower than numberUnreadAndTotalDataObjects, which also counts usable objects
   * nobody was ever granted.
   */
  public InactiveAndTotalResult getNumberUnreadAndGrantedDataObjects() {
    return numberUnreadAndGrantedDataObjects;
  }

  public void setNumberUnreadAndGrantedDataObjects(
      InactiveAndTotalResult numberUnreadAndGrantedDataObjects) {
    this.numberUnreadAndGrantedDataObjects = numberUnreadAndGrantedDataObjects;
  }

  /**
   * Access Utilization. Granted (user, object) pairs, and how many were used in the window. Total
   * minus active is the idle-pair volume.
   */
  public InactiveAndTotalResult getNumberUnusedAndTotalGrantedPairs() {
    return numberUnusedAndTotalGrantedPairs;
  }

  public void setNumberUnusedAndTotalGrantedPairs(
      InactiveAndTotalResult numberUnusedAndTotalGrantedPairs) {
    this.numberUnusedAndTotalGrantedPairs = numberUnusedAndTotalGrantedPairs;
  }

  /**
   * Average Access per User: granted pairs over users with access. Null when nobody has access.
   */
  public Double getAverageAccessPerUser() {
    return averageAccessPerUser;
  }

  public void setAverageAccessPerUser(Double averageAccessPerUser) {
    this.averageAccessPerUser = averageAccessPerUser;
  }

  /**
   * Per object: the size of its audience and how much of that audience is real.
   */
  public DataObjectInsightsResultConnectionResult getDataObjectInsights() {
    return dataObjectInsights;
  }

  public void setDataObjectInsights(DataObjectInsightsResultConnectionResult dataObjectInsights) {
    this.dataObjectInsights = dataObjectInsights;
  }

  public List<QueryDistribution> getDataObjectQueryDistribution() {
    return dataObjectQueryDistribution;
  }

  public void setDataObjectQueryDistribution(List<QueryDistribution> dataObjectQueryDistribution) {
    this.dataObjectQueryDistribution = dataObjectQueryDistribution;
  }

  /**
   * Per user: how much they can reach, and how much of it they touch.
   */
  public UserInsightsResultConnectionResult getUserInsights() {
    return userInsights;
  }

  public void setUserInsights(UserInsightsResultConnectionResult userInsights) {
    this.userInsights = userInsights;
  }

  public List<QueryDistribution> getUserQueryDistribution() {
    return userQueryDistribution;
  }

  public void setUserQueryDistribution(List<QueryDistribution> userQueryDistribution) {
    this.userQueryDistribution = userQueryDistribution;
  }

  /**
   * Per access control: how much of what it grants goes unexercised, on both of its axes.
   */
  public AccessControlInsightsResultConnectionResult getAccessControlInsights() {
    return accessControlInsights;
  }

  public void setAccessControlInsights(
      AccessControlInsightsResultConnectionResult accessControlInsights) {
    this.accessControlInsights = accessControlInsights;
  }

  public List<QueryDistribution> getAccessControlQueryDistribution() {
    return accessControlQueryDistribution;
  }

  public void setAccessControlQueryDistribution(
      List<QueryDistribution> accessControlQueryDistribution) {
    this.accessControlQueryDistribution = accessControlQueryDistribution;
  }

  /**
   * The widgets above on earlier days. Not read from this snapshot.
   */
  public MetricsHistoryResult getHistory() {
    return history;
  }

  public void setHistory(MetricsHistoryResult history) {
    this.history = history;
  }

  @Override
  public String toString() {
    return "MetricsResult{computedAt='" + computedAt + "', usageFrom='" + usageFrom + "', usageTo='" + usageTo + "', numberUnusedAndTotalAccessControls='" + numberUnusedAndTotalAccessControls + "', numberUnreadAndTotalDataObjects='" + numberUnreadAndTotalDataObjects + "', numberInactiveAndTotalUsersWithAccess='" + numberInactiveAndTotalUsersWithAccess + "', numberUsersWithAccess='" + numberUsersWithAccess + "', numberUnreadAndGrantedDataObjects='" + numberUnreadAndGrantedDataObjects + "', numberUnusedAndTotalGrantedPairs='" + numberUnusedAndTotalGrantedPairs + "', averageAccessPerUser='" + averageAccessPerUser + "', dataObjectInsights='" + dataObjectInsights + "', dataObjectQueryDistribution='" + dataObjectQueryDistribution + "', userInsights='" + userInsights + "', userQueryDistribution='" + userQueryDistribution + "', accessControlInsights='" + accessControlInsights + "', accessControlQueryDistribution='" + accessControlQueryDistribution + "', history='" + history + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MetricsResult that = (MetricsResult) o;
    return Objects.equals(computedAt, that.computedAt) &&
        Objects.equals(usageFrom, that.usageFrom) &&
        Objects.equals(usageTo, that.usageTo) &&
        Objects.equals(numberUnusedAndTotalAccessControls, that.numberUnusedAndTotalAccessControls) &&
        Objects.equals(numberUnreadAndTotalDataObjects, that.numberUnreadAndTotalDataObjects) &&
        Objects.equals(numberInactiveAndTotalUsersWithAccess, that.numberInactiveAndTotalUsersWithAccess) &&
        Objects.equals(numberUsersWithAccess, that.numberUsersWithAccess) &&
        Objects.equals(numberUnreadAndGrantedDataObjects, that.numberUnreadAndGrantedDataObjects) &&
        Objects.equals(numberUnusedAndTotalGrantedPairs, that.numberUnusedAndTotalGrantedPairs) &&
        Objects.equals(averageAccessPerUser, that.averageAccessPerUser) &&
        Objects.equals(dataObjectInsights, that.dataObjectInsights) &&
        Objects.equals(dataObjectQueryDistribution, that.dataObjectQueryDistribution) &&
        Objects.equals(userInsights, that.userInsights) &&
        Objects.equals(userQueryDistribution, that.userQueryDistribution) &&
        Objects.equals(accessControlInsights, that.accessControlInsights) &&
        Objects.equals(accessControlQueryDistribution, that.accessControlQueryDistribution) &&
        Objects.equals(history, that.history);
  }

  @Override
  public int hashCode() {
    return Objects.hash(computedAt, usageFrom, usageTo, numberUnusedAndTotalAccessControls, numberUnreadAndTotalDataObjects, numberInactiveAndTotalUsersWithAccess, numberUsersWithAccess, numberUnreadAndGrantedDataObjects, numberUnusedAndTotalGrantedPairs, averageAccessPerUser, dataObjectInsights, dataObjectQueryDistribution, userInsights, userQueryDistribution, accessControlInsights, accessControlQueryDistribution, history);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * When the snapshot was computed. Usage ingested after this is not reflected until the next one.
     */
    private Instant computedAt;

    /**
     * The usage window the numbers cover, as a half-open interval: usage on or after usageFrom and
     * strictly before usageTo. Usage newer than usageTo may already be ingested without being
     * reflected here, which is what makes this distinct from computedAt. Null until a recompute has
     * run. Both are day boundaries in UTC, because usage is recorded per day.
     */
    private Instant usageFrom;

    private Instant usageTo;

    /**
     * Access controls in total, and how many had something used through them in the window. Also known as Grants in Use: active over total is the share of access controls someone used.
     */
    private InactiveAndTotalResult numberUnusedAndTotalAccessControls;

    /**
     * Data objects in total, and how many were used in the window.
     */
    private InactiveAndTotalResult numberUnreadAndTotalDataObjects;

    /**
     * Users who can reach at least one object, and how many of them used something in the window.
     * The total deliberately excludes users with no access at all: they cannot be idle in any
     * interesting sense, and counting them would make this track headcount rather than behaviour.
     * Also known as Active Users: active over total is the share of users with access who used it.
     */
    private InactiveAndTotalResult numberInactiveAndTotalUsersWithAccess;

    /**
     * All users, and how many of them can reach at least one object. Note that active means "has
     * access" here rather than "used something", unlike the three widgets above.
     */
    private InactiveAndTotalResult numberUsersWithAccess;

    /**
     * Data in Use. Usable objects that carry a grant, and how many of those were used in the
     * window -- narrower than numberUnreadAndTotalDataObjects, which also counts usable objects
     * nobody was ever granted.
     */
    private InactiveAndTotalResult numberUnreadAndGrantedDataObjects;

    /**
     * Access Utilization. Granted (user, object) pairs, and how many were used in the window. Total
     * minus active is the idle-pair volume.
     */
    private InactiveAndTotalResult numberUnusedAndTotalGrantedPairs;

    /**
     * Average Access per User: granted pairs over users with access. Null when nobody has access.
     */
    private Double averageAccessPerUser;

    /**
     * Per object: the size of its audience and how much of that audience is real.
     */
    private DataObjectInsightsResultConnectionResult dataObjectInsights;

    private List<QueryDistribution> dataObjectQueryDistribution;

    /**
     * Per user: how much they can reach, and how much of it they touch.
     */
    private UserInsightsResultConnectionResult userInsights;

    private List<QueryDistribution> userQueryDistribution;

    /**
     * Per access control: how much of what it grants goes unexercised, on both of its axes.
     */
    private AccessControlInsightsResultConnectionResult accessControlInsights;

    private List<QueryDistribution> accessControlQueryDistribution;

    /**
     * The widgets above on earlier days. Not read from this snapshot.
     */
    private MetricsHistoryResult history;

    public MetricsResult build() {
      MetricsResult result = new MetricsResult();
      result.computedAt = this.computedAt;
      result.usageFrom = this.usageFrom;
      result.usageTo = this.usageTo;
      result.numberUnusedAndTotalAccessControls = this.numberUnusedAndTotalAccessControls;
      result.numberUnreadAndTotalDataObjects = this.numberUnreadAndTotalDataObjects;
      result.numberInactiveAndTotalUsersWithAccess = this.numberInactiveAndTotalUsersWithAccess;
      result.numberUsersWithAccess = this.numberUsersWithAccess;
      result.numberUnreadAndGrantedDataObjects = this.numberUnreadAndGrantedDataObjects;
      result.numberUnusedAndTotalGrantedPairs = this.numberUnusedAndTotalGrantedPairs;
      result.averageAccessPerUser = this.averageAccessPerUser;
      result.dataObjectInsights = this.dataObjectInsights;
      result.dataObjectQueryDistribution = this.dataObjectQueryDistribution;
      result.userInsights = this.userInsights;
      result.userQueryDistribution = this.userQueryDistribution;
      result.accessControlInsights = this.accessControlInsights;
      result.accessControlQueryDistribution = this.accessControlQueryDistribution;
      result.history = this.history;
      return result;
    }

    /**
     * When the snapshot was computed. Usage ingested after this is not reflected until the next one.
     */
    public Builder computedAt(Instant computedAt) {
      this.computedAt = computedAt;
      return this;
    }

    /**
     * The usage window the numbers cover, as a half-open interval: usage on or after usageFrom and
     * strictly before usageTo. Usage newer than usageTo may already be ingested without being
     * reflected here, which is what makes this distinct from computedAt. Null until a recompute has
     * run. Both are day boundaries in UTC, because usage is recorded per day.
     */
    public Builder usageFrom(Instant usageFrom) {
      this.usageFrom = usageFrom;
      return this;
    }

    public Builder usageTo(Instant usageTo) {
      this.usageTo = usageTo;
      return this;
    }

    /**
     * Access controls in total, and how many had something used through them in the window. Also known as Grants in Use: active over total is the share of access controls someone used.
     */
    public Builder numberUnusedAndTotalAccessControls(
        InactiveAndTotalResult numberUnusedAndTotalAccessControls) {
      this.numberUnusedAndTotalAccessControls = numberUnusedAndTotalAccessControls;
      return this;
    }

    /**
     * Data objects in total, and how many were used in the window.
     */
    public Builder numberUnreadAndTotalDataObjects(
        InactiveAndTotalResult numberUnreadAndTotalDataObjects) {
      this.numberUnreadAndTotalDataObjects = numberUnreadAndTotalDataObjects;
      return this;
    }

    /**
     * Users who can reach at least one object, and how many of them used something in the window.
     * The total deliberately excludes users with no access at all: they cannot be idle in any
     * interesting sense, and counting them would make this track headcount rather than behaviour.
     * Also known as Active Users: active over total is the share of users with access who used it.
     */
    public Builder numberInactiveAndTotalUsersWithAccess(
        InactiveAndTotalResult numberInactiveAndTotalUsersWithAccess) {
      this.numberInactiveAndTotalUsersWithAccess = numberInactiveAndTotalUsersWithAccess;
      return this;
    }

    /**
     * All users, and how many of them can reach at least one object. Note that active means "has
     * access" here rather than "used something", unlike the three widgets above.
     */
    public Builder numberUsersWithAccess(InactiveAndTotalResult numberUsersWithAccess) {
      this.numberUsersWithAccess = numberUsersWithAccess;
      return this;
    }

    /**
     * Data in Use. Usable objects that carry a grant, and how many of those were used in the
     * window -- narrower than numberUnreadAndTotalDataObjects, which also counts usable objects
     * nobody was ever granted.
     */
    public Builder numberUnreadAndGrantedDataObjects(
        InactiveAndTotalResult numberUnreadAndGrantedDataObjects) {
      this.numberUnreadAndGrantedDataObjects = numberUnreadAndGrantedDataObjects;
      return this;
    }

    /**
     * Access Utilization. Granted (user, object) pairs, and how many were used in the window. Total
     * minus active is the idle-pair volume.
     */
    public Builder numberUnusedAndTotalGrantedPairs(
        InactiveAndTotalResult numberUnusedAndTotalGrantedPairs) {
      this.numberUnusedAndTotalGrantedPairs = numberUnusedAndTotalGrantedPairs;
      return this;
    }

    /**
     * Average Access per User: granted pairs over users with access. Null when nobody has access.
     */
    public Builder averageAccessPerUser(Double averageAccessPerUser) {
      this.averageAccessPerUser = averageAccessPerUser;
      return this;
    }

    /**
     * Per object: the size of its audience and how much of that audience is real.
     */
    public Builder dataObjectInsights(DataObjectInsightsResultConnectionResult dataObjectInsights) {
      this.dataObjectInsights = dataObjectInsights;
      return this;
    }

    public Builder dataObjectQueryDistribution(
        List<QueryDistribution> dataObjectQueryDistribution) {
      this.dataObjectQueryDistribution = dataObjectQueryDistribution;
      return this;
    }

    /**
     * Per user: how much they can reach, and how much of it they touch.
     */
    public Builder userInsights(UserInsightsResultConnectionResult userInsights) {
      this.userInsights = userInsights;
      return this;
    }

    public Builder userQueryDistribution(List<QueryDistribution> userQueryDistribution) {
      this.userQueryDistribution = userQueryDistribution;
      return this;
    }

    /**
     * Per access control: how much of what it grants goes unexercised, on both of its axes.
     */
    public Builder accessControlInsights(
        AccessControlInsightsResultConnectionResult accessControlInsights) {
      this.accessControlInsights = accessControlInsights;
      return this;
    }

    public Builder accessControlQueryDistribution(
        List<QueryDistribution> accessControlQueryDistribution) {
      this.accessControlQueryDistribution = accessControlQueryDistribution;
      return this;
    }

    /**
     * The widgets above on earlier days. Not read from this snapshot.
     */
    public Builder history(MetricsHistoryResult history) {
      this.history = history;
      return this;
    }
  }
}
