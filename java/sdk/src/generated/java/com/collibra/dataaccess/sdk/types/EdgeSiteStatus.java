package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The health status of an Edge site. HEALTHY and UNHEALTHY are both considered up and running; any other value means the site is down.
 */
@Generated
public enum EdgeSiteStatus {
  UNKNOWN,

  HEALTHY,

  UNHEALTHY,

  OFFLINE,

  PENDING
}
