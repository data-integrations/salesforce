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

package io.cdap.plugin.salesforce.plugin.source.batch;

import com.sforce.async.OperationEnum;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.salesforce.plugin.source.batch.util.SalesforceSourceConstants;
import io.cdap.plugin.salesforce.plugin.source.batch.util.SalesforceSplitUtil;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Unit tests for operation validation in {@link SalesforceBaseSourceConfig}.
 */
public class SalesforceBaseSourceConfigTest {

  @Test
  public void testValidOperationsAccepted() {
    for (String operation : Arrays.asList(null, "query", "queryAll")) {
      SalesforceSourceConfig config = new SalesforceSourceConfigBuilder()
        .setOperation(operation)
        .build();
      MockFailureCollector collector = new MockFailureCollector();
      config.validateFilters(collector);
      Assert.assertTrue("Expected no validation failures for operation: " + operation,
                        collector.getValidationFailures().isEmpty());
    }
  }

  @Test
  public void testNonQueryOperationEnumValuesRejected() {
    for (OperationEnum op : OperationEnum.values()) {
      if (SalesforceSplitUtil.ALLOWED_QUERY_OPERATIONS.contains(op)) {
        continue;
      }
      assertInvalidOperation(op.name());
    }
  }

  @Test
  public void testUnknownAndWrongCaseOperationsRejected() {
    for (String operation : Arrays.asList("", " ", "QUERY", "QUERYALL", "invalid", " query ")) {
      assertInvalidOperation(operation);
    }
  }

  private void assertInvalidOperation(String operation) {
    SalesforceSourceConfig config = new SalesforceSourceConfigBuilder()
      .setOperation(operation)
      .build();
    MockFailureCollector collector = new MockFailureCollector();
    config.validateFilters(collector);
    Assert.assertEquals("Expected 1 failure for operation: " + operation,
                        1, collector.getValidationFailures().size());
    ValidationFailure failure = collector.getValidationFailures().get(0);
    Assert.assertEquals(
      String.format("Invalid Query Operation: '%s'. Valid operation values are query and queryAll.", operation),
      failure.getMessage());
    Assert.assertEquals(SalesforceSourceConstants.PROPERTY_OPERATION,
                        failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }
}
