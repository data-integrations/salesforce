/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.salesforce.plugin.source.batch.util;

import com.sforce.async.OperationEnum;
import io.cdap.plugin.salesforce.InvalidConfigException;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Arrays;

/**
 * Unit tests for operation parsing in {@link SalesforceSplitUtil}.
 */
public class SalesforceSplitUtilTest {

  @Test
  public void testAllowedOperationsReturnEnum() {
    Assert.assertEquals(OperationEnum.query, SalesforceSplitUtil.getOperationEnum("query"));
    Assert.assertEquals(OperationEnum.queryAll, SalesforceSplitUtil.getOperationEnum("queryAll"));
  }

  @Test
  public void testNonQueryOperationEnumValuesRejected() {
    for (OperationEnum op : OperationEnum.values()) {
      if (SalesforceSplitUtil.ALLOWED_QUERY_OPERATIONS.contains(op)) {
        continue;
      }
      assertUnsupportedOperation(op.name());
    }
  }

  @Test
  public void testInvalidAndNullOperationsRejected() {
    for (String operation : Arrays.asList(null, "", " ", "QUERY", "QUERYALL", "invalid")) {
      assertUnsupportedOperation(operation);
    }
  }

  @Test
  public void testGetQuerySplitsRejectsMutatingOperationBeforeCallingBulkConnection() {
    BulkConnectionRetryWrapper bulkConnection = Mockito.mock(BulkConnectionRetryWrapper.class);
    try {
      SalesforceSplitUtil.getQuerySplits("SELECT Id FROM Account", bulkConnection, false, "delete");
      Assert.fail("Expected InvalidConfigException for mutating operation");
    } catch (InvalidConfigException e) {
      Assert.assertEquals(SalesforceSourceConstants.PROPERTY_OPERATION, e.getProperty());
    }
    Mockito.verifyZeroInteractions(bulkConnection);
  }

  private void assertUnsupportedOperation(String operation) {
    try {
      SalesforceSplitUtil.getOperationEnum(operation);
      Assert.fail("Expected InvalidConfigException for operation: " + operation);
    } catch (InvalidConfigException e) {
      Assert.assertEquals(SalesforceSourceConstants.PROPERTY_OPERATION, e.getProperty());
      Assert.assertEquals(
        String.format("Unsupported value for operation: %s. Valid operation values are query and queryAll.",
                      operation),
        e.getMessage());
    }
  }
}
