package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible statuses for an access request.
 */
@Generated
public enum AccessRequestStatus {
  /**
   * The access request is created
   */
  Created,

  Approval,

  /**
   * The access request must be implemented by the data owners.
   */
  Implementation,

  /**
   * The access request has been closed.
   */
  Closed,

  DataShareImplementation,

  DataShareAccept
}
