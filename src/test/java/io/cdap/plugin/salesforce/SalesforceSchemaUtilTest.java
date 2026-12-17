/*
 * Copyright © 2019 Cask Data, Inc.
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
package io.cdap.plugin.salesforce;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sforce.soap.partner.Field;
import com.sforce.soap.partner.FieldType;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.etl.mock.common.MockPipelineConfigurer;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.salesforce.plugin.SalesforceConnectorInfo;
import io.cdap.plugin.salesforce.plugin.sink.batch.CSVRecord;
import io.cdap.plugin.salesforce.plugin.sink.batch.FileUploadSobject;
import io.cdap.plugin.salesforce.plugin.sink.batch.StructuredRecordToCSVRecordTransformer;
import io.cdap.plugin.salesforce.plugin.source.batch.SalesforceBatchMultiSource;
import io.cdap.plugin.salesforce.plugin.source.batch.SalesforceBatchSource;
import io.cdap.plugin.salesforce.plugin.source.batch.SalesforceMultiSourceConfig;
import io.cdap.plugin.salesforce.plugin.source.batch.SalesforceSourceConfig;
import io.cdap.plugin.salesforce.plugin.source.streaming.SalesforceStreamingSource;
import io.cdap.plugin.salesforce.plugin.source.streaming.SalesforceStreamingSourceConfig;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SalesforceSchemaUtilTest {

  @Rule
  public ExpectedException thrown = ExpectedException.none();

  @Test
  public void testGetSchemaWithFields() {
    String opportunity = "Opportunity";
    String account = "Account";
    String contacts = "Contacts";
    String owner = "Owner";

    List<SObjectDescriptor.FieldDescriptor> fieldDescriptors = Stream
      .of("Id", "Name", "Amount", "Percent", "ConversionRate", "IsWon", "CreatedDate", "CreatedDateTime", "CreatedTime")
      .map(name -> getFieldWithType(name, FieldType.anyType, false))
      .map(SObjectDescriptor.FieldDescriptor::new)
      .collect(Collectors.toList());

    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Arrays.asList(account, "NumberOfEmployees"), null, SalesforceFunctionType.NONE));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("Id"), "IdAlias", SalesforceFunctionType.NONE));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("CNT"), "Cnt", SalesforceFunctionType.LONG_REQUIRED));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("CreatedDate"), "Mx", SalesforceFunctionType.IDENTITY));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("CreatedDateTime"), "DayOnlyFunc", SalesforceFunctionType.DATE));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("Percent"), "GroupingFunc", SalesforceFunctionType.INT_REQUIRED));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("Amount"), "AvgFunc", SalesforceFunctionType.DOUBLE));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("CreatedDateTime"), "CalMonFunc", SalesforceFunctionType.INT));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Collections.singletonList("Amount"), "SumFunc", SalesforceFunctionType.NUMERIC));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
      Arrays.asList(account, "NumberOfEmployees"), "SumRelFunc", SalesforceFunctionType.NUMERIC));

    SObjectDescriptor childSObject = new SObjectDescriptor(contacts, Arrays.asList(
      new SObjectDescriptor.FieldDescriptor(
        Collections.singletonList("FirstName"), null, SalesforceFunctionType.NONE),
      new SObjectDescriptor.FieldDescriptor(
        Arrays.asList(owner, "Status"), null, SalesforceFunctionType.NONE)));

    SObjectDescriptor sObjectDescriptor =
      new SObjectDescriptor(opportunity, fieldDescriptors, Collections.singletonList(childSObject));

    Map<String, Field> opportunityFields = new LinkedHashMap<>();
    opportunityFields.put("Id", getFieldWithType("Id", FieldType._long, false));
    opportunityFields.put("Name", getFieldWithType("Name", FieldType.string, false));
    opportunityFields.put("Amount", getFieldWithType("Amount", FieldType.currency, true));
    opportunityFields.put("Percent", getFieldWithType("Percent", FieldType.percent, true));
    opportunityFields.put("ConversionRate", getFieldWithType("ConversionRate", FieldType._double, true));
    opportunityFields.put("IsWon", getFieldWithType("IsWon", FieldType._boolean, false));
    opportunityFields.put("CreatedDate", getFieldWithType("CreatedDate", FieldType.date, false));
    opportunityFields.put("CreatedDateTime", getFieldWithType("CreatedDateTime", FieldType.datetime, false));
    opportunityFields.put("CreatedTime", getFieldWithType("CreatedTime", FieldType.time, false));

    Map<String, Field> accountFields = new LinkedHashMap<>();
    accountFields.put("NumberOfEmployees", getFieldWithType("NumberOfEmployees", FieldType._long, false));

    Map<String, Field> contactsFields = new LinkedHashMap<>();
    contactsFields.put("FirstName", getFieldWithType("FirstName", FieldType.string, false));

    Map<String, Field> ownerFields = new LinkedHashMap<>();
    ownerFields.put("Status", getFieldWithType("Status", FieldType.string, false));

    Map<String, Map<String, Field>> holder = new HashMap<>();
    holder.put(opportunity, opportunityFields);
    holder.put(String.join(".", opportunity, account), accountFields);
    holder.put(String.join(".", opportunity, contacts), contactsFields);
    holder.put(String.join(".", opportunity, contacts, owner), ownerFields);
    SObjectsDescribeResult describeResult = SObjectsDescribeResult.of(holder);

    Schema actualSchema = SalesforceSchemaUtil.getSchemaWithFields(sObjectDescriptor, describeResult);

    Schema expectedSchema =
      Schema.recordOf("output",
                      Schema.Field.of("Id", Schema.of(Schema.Type.LONG)),
                      Schema.Field.of("Name", Schema.of(Schema.Type.STRING)),
                      Schema.Field.of("Amount", Schema.nullableOf(Schema.of(Schema.Type.DOUBLE))),
                      Schema.Field.of("Percent",
                                      Schema.nullableOf(Schema.of(Schema.Type.DOUBLE))),
                      Schema.Field.of("ConversionRate",
                                      Schema.nullableOf(Schema.of(Schema.Type.DOUBLE))),
                      Schema.Field.of("IsWon", Schema.of(Schema.Type.BOOLEAN)),
                      Schema.Field.of("CreatedDate", Schema.of(Schema.LogicalType.DATE)),
                      Schema.Field.of("CreatedDateTime",
                                      Schema.of(Schema.LogicalType.TIMESTAMP_MICROS)),
                      Schema.Field.of("CreatedTime", Schema.of(Schema.LogicalType.TIME_MICROS)),
                      Schema.Field.of("Account_NumberOfEmployees",
                                      Schema.nullableOf(Schema.of(Schema.Type.LONG))),
                      Schema.Field.of("IdAlias", Schema.of(Schema.Type.LONG)),
                      Schema.Field.of("Cnt", Schema.of(Schema.Type.LONG)),
                      Schema.Field.of("Mx", Schema.of(Schema.LogicalType.DATE)),
                      Schema.Field.of("DayOnlyFunc", Schema.of(Schema.LogicalType.DATE)),
                      Schema.Field.of("GroupingFunc", Schema.of(Schema.Type.INT)),
                      Schema.Field.of("AvgFunc",
                                      Schema.nullableOf(Schema.of(Schema.Type.DOUBLE))),
                      Schema.Field.of("CalMonFunc", Schema.of(Schema.Type.INT)),
                      Schema.Field.of("SumFunc",
                                      Schema.nullableOf(Schema.of(Schema.Type.DOUBLE))),
                      Schema.Field.of("SumRelFunc",
                                      Schema.nullableOf(Schema.of(Schema.Type.LONG))),
                      Schema.Field.of(contacts,
                                      Schema.arrayOf(Schema.recordOf(contacts,
                                                                     Schema.Field.of("FirstName", Schema.of(
                                                                       Schema.Type.STRING)),
                                                                     Schema.Field.of("Owner_Status",
                                                                                     Schema.nullableOf(
                                                                                       Schema.of(
                                                                                         Schema.Type.STRING)))))));

    Assert.assertEquals(expectedSchema, actualSchema);

    // Parse the schema as Avro schema to make sure all names are accepted by Avro
    new org.apache.avro.Schema.Parser().parse(actualSchema.toString());
  }

  @Test
  public void testSchemaWithSetAllFieldsNullable() {
    String objectName = "CustomTable";

    List<SObjectDescriptor.FieldDescriptor> fieldDescriptors = Stream
            .of("Name", "Value", "CreatedDate", "UpdatedDate")
            .map(name -> getFieldWithType(name, FieldType.anyType, false))
            .map(SObjectDescriptor.FieldDescriptor::new)
            .collect(Collectors.toList());
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
            Collections.singletonList("Name"), null, SalesforceFunctionType.NONE));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
            Collections.singletonList("Value"), null, SalesforceFunctionType.NONE));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
            Collections.singletonList("CreatedDate"), null, SalesforceFunctionType.NONE));
    fieldDescriptors.add(new SObjectDescriptor.FieldDescriptor(
        Collections.singletonList("UpdatedDate"), null, SalesforceFunctionType.NONE));
    SObjectDescriptor sObjectDescriptor = new SObjectDescriptor(objectName, fieldDescriptors, ImmutableList.of());

    Map<String, Field> objectFields = new LinkedHashMap<>();
    objectFields.put("Name", getCustomFieldWithType("Name", FieldType.string, false));
    objectFields.put("Value", getCustomFieldWithType("Value", FieldType.currency, false));
    objectFields.put("CreatedDate", getCustomFieldWithType("CreatedDate", FieldType.date, false));
    objectFields.put("UpdatedDate", getCustomFieldWithType("UpdatedDate", FieldType.date, false));
    SObjectsDescribeResult describeResult = SObjectsDescribeResult.of(ImmutableMap.of(objectName, objectFields));

    // Testing case with flag setAllCustomFieldsNullable = true
    Schema expectedSchema = Schema.recordOf("output",
            Schema.Field.of("Name", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
            Schema.Field.of("Value", Schema.nullableOf(Schema.of(Schema.Type.DOUBLE))),
            Schema.Field.of("CreatedDate", Schema.nullableOf(Schema.of(Schema.LogicalType.DATE))),
            Schema.Field.of("UpdatedDate", Schema.nullableOf(Schema.of(Schema.LogicalType.DATE)))
    );

    Schema actualSchema = SalesforceSchemaUtil.getSchemaWithFields(sObjectDescriptor, describeResult, true);

    Assert.assertEquals(expectedSchema, actualSchema);

    // Testing case with flag setAllCustomFieldsNullable = false
    expectedSchema = Schema.recordOf("output",
            Schema.Field.of("Name", Schema.of(Schema.Type.STRING)),
            Schema.Field.of("Value", Schema.of(Schema.Type.DOUBLE)),
            Schema.Field.of("CreatedDate", Schema.of(Schema.LogicalType.DATE)),
            Schema.Field.of("UpdatedDate", Schema.of(Schema.LogicalType.DATE))
    );

    actualSchema = SalesforceSchemaUtil.getSchemaWithFields(sObjectDescriptor, describeResult, false);

    Assert.assertEquals(expectedSchema, actualSchema);
  }

  @Test
  public void testValidateSupportedFieldSchemas() {
    Schema schema = Schema.recordOf("schema",
      Schema.Field.of("IntField", Schema.of(Schema.Type.INT)),
      Schema.Field.of("LongField", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("DoubleField", Schema.nullableOf(Schema.of(Schema.Type.DOUBLE))),
      Schema.Field.of("BooleanField", Schema.nullableOf(Schema.of(Schema.Type.BOOLEAN))),
      Schema.Field.of("DateField", Schema.of(Schema.LogicalType.DATE)),
      Schema.Field.of("TimestampField", Schema.nullableOf(Schema.of(Schema.LogicalType.TIMESTAMP_MICROS))),
      Schema.Field.of("TimeField", Schema.of(Schema.LogicalType.TIMESTAMP_MICROS)),
      Schema.Field.of("StringField", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("ArrayField", Schema.arrayOf(Schema.of(Schema.Type.STRING))));

    MockFailureCollector collector = new MockFailureCollector();
    SalesforceSchemaUtil.validateFieldSchemas(schema, collector);
  }

  @Test
  public void testValidateUnsupportedFieldSchema() {
    Schema schema = Schema.recordOf("schema",
      Schema.Field.of("IntField", Schema.of(Schema.Type.INT)),
      Schema.Field.of("BytesField", Schema.of(Schema.Type.BYTES)));

    MockFailureCollector collector = new MockFailureCollector();
    SalesforceSchemaUtil.validateFieldSchemas(schema, collector);
    Assert.assertEquals(1, collector.getValidationFailures().size());
  }

  @Test
  public void testCheckCompatibilitySuccess() {
    Schema actualSchema = Schema.recordOf("actualSchema",
      Schema.Field.of("Id", Schema.of(Schema.Type.INT)),
      Schema.Field.of("StartDate", Schema.nullableOf(Schema.of(Schema.LogicalType.DATE))),
      Schema.Field.of("ExtraField", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("Comment", Schema.of(Schema.Type.STRING)));

    Schema providedSchema = Schema.recordOf("providedSchema",
      Schema.Field.of("Id", Schema.of(Schema.Type.INT)),
      Schema.Field.of("StartDate", Schema.nullableOf(Schema.of(Schema.LogicalType.DATE))),
      Schema.Field.of("Comment", Schema.nullableOf(Schema.of(Schema.Type.STRING))));

    SalesforceSchemaUtil.checkCompatibility(actualSchema, providedSchema);
  }

  @Test
  public void testCheckCompatibilityMissingField() {
    Schema actualSchema = Schema.recordOf("actualSchema",
      Schema.Field.of("Comment", Schema.of(Schema.Type.STRING)));

    Schema providedSchema = Schema.recordOf("providedSchema",
      Schema.Field.of("Id", Schema.of(Schema.Type.INT)));

    thrown.expect(IllegalArgumentException.class);

    SalesforceSchemaUtil.checkCompatibility(actualSchema, providedSchema);
  }

  @Test
  public void testCheckCompatibilityIncorrectType() {
    Schema actualSchema = Schema.recordOf("actualSchema",
      Schema.Field.of("Id", Schema.of(Schema.Type.STRING)));

    Schema providedSchema = Schema.recordOf("providedSchema",
      Schema.Field.of("Id", Schema.of(Schema.Type.INT)));

    thrown.expect(IllegalArgumentException.class);

    SalesforceSchemaUtil.checkCompatibility(actualSchema, providedSchema);
  }

  @Test
  public void testCheckCompatibilityIncorrectLogicalType() {
    Schema actualSchema = Schema.recordOf("actualSchema",
      Schema.Field.of("CreatedDateTime", Schema.of(Schema.LogicalType.TIMESTAMP_MICROS)));

    Schema providedSchema = Schema.recordOf("providedSchema",
      Schema.Field.of("CreatedDateTime", Schema.of(Schema.LogicalType.TIME_MICROS)));

    thrown.expect(IllegalArgumentException.class);

    SalesforceSchemaUtil.checkCompatibility(actualSchema, providedSchema);
  }

  @Test
  public void testCheckCompatibilityIncorrectNullability() {
    Schema actualSchema = Schema.recordOf("actualSchema",
      Schema.Field.of("Id", Schema.nullableOf(Schema.of(Schema.Type.INT))));

    Schema providedSchema = Schema.recordOf("providedSchema",
      Schema.Field.of("Id", Schema.of(Schema.Type.INT)));

    thrown.expect(IllegalArgumentException.class);

    SalesforceSchemaUtil.checkCompatibility(actualSchema, providedSchema);
  }

  private Field getCustomFieldWithType(String name, FieldType type, boolean isNillable) {
    Field customField = getFieldWithType(name, type, isNillable);
    customField.setCustom(true);
    return customField;

  }

  private Field getFieldWithType(String name, FieldType type, boolean isNillable) {
    Field field = new Field();
    field.setName(name);
    field.setType(type);
    field.setNillable(isNillable);

    return field;
  }

  @Test
  public void testSourceSchemaNotNullIfConnectionMacroAndImportManually() {
    Schema schema = Schema.recordOf("output",
                                    Schema.Field.of("Id",
                                                    Schema.of(Schema.Type.STRING)));
    SalesforceSourceConfig mockConfig = Mockito.mock(SalesforceSourceConfig.class);
    MockPipelineConfigurer mockPipelineConfigurer = new MockPipelineConfigurer(null);
    SalesforceBatchSource source = new SalesforceBatchSource(mockConfig);
    SalesforceConnectorInfo mockConnection = Mockito.mock(SalesforceConnectorInfo.class);
    Mockito.when(mockConfig.getConnection()).thenReturn(mockConnection);
    Mockito.when(mockConfig.getConnection().canAttemptToEstablishConnection()).thenReturn(false);
    Mockito.when(mockConfig.getSchema()).thenReturn(schema);
    source.configurePipeline(mockPipelineConfigurer);
    Assert.assertNotNull(mockPipelineConfigurer.getOutputSchema());
    Assert.assertEquals(mockPipelineConfigurer.getOutputSchema(), schema);
  }

  @Test
  public void testStreamingSchemaNotNullIfConnectionMacroAndImportManually() {
    Schema schema = Schema.recordOf("output",
                                    Schema.Field.of("Id",
                                                    Schema.of(Schema.Type.STRING)));
    SalesforceStreamingSourceConfig mockConfig = Mockito.mock(SalesforceStreamingSourceConfig.class);
    MockPipelineConfigurer mockPipelineConfigurer = new MockPipelineConfigurer(null);
    SalesforceStreamingSource source = new SalesforceStreamingSource(mockConfig);
    SalesforceConnectorInfo mockConnection = Mockito.mock(SalesforceConnectorInfo.class);
    Mockito.when(mockConfig.getConnection()).thenReturn(mockConnection);
    mockConfig.referenceName = "TestStreaming";
    Mockito.when(mockConfig.getConnection().canAttemptToEstablishConnection()).thenReturn(false);
    Mockito.when(mockConfig.getSchema()).thenReturn(schema);
    source.configurePipeline(mockPipelineConfigurer);
    Assert.assertNotNull(mockPipelineConfigurer.getOutputSchema());
    Assert.assertEquals(mockPipelineConfigurer.getOutputSchema(), schema);
  }

  @Test
  public void testMultiSourceSchemaNotNullIfConnectionMacroAndImportManually() {
    SalesforceMultiSourceConfig mockConfig = Mockito.mock(SalesforceMultiSourceConfig.class);
    MockPipelineConfigurer mockPipelineConfigurer = new MockPipelineConfigurer(null);
    SalesforceBatchMultiSource source = new SalesforceBatchMultiSource(mockConfig);
    mockConfig.referenceName = "TestStreaming";
    SalesforceConnectorInfo mockConnection = Mockito.mock(SalesforceConnectorInfo.class);
    Mockito.when(mockConfig.getConnection()).thenReturn(mockConnection);
    Mockito.when(mockConfig.getConnection().canAttemptToEstablishConnection()).thenReturn(false);
    source.configurePipeline(mockPipelineConfigurer);
    Assert.assertNull(mockPipelineConfigurer.getOutputSchema());
  }

  @Test
  public void testTransformWithAttachment() {
    Schema schema = Schema.recordOf("Schema",
                                    Schema.Field.of("Id", Schema.of(Schema.Type.INT)),
                                    Schema.Field.of("Name", Schema.of(Schema.Type.STRING)),
                                    Schema.Field.of("Body", Schema.of(Schema.Type.STRING)));
    StructuredRecord.Builder builder = StructuredRecord.builder(schema);
    StructuredRecord record = builder.set("Id", 1)
      .set("Name", "attachment.pdf").set("Body", "base64-encoded value").build();
    FileUploadSobject sObjectName = FileUploadSobject.Attachment;
    // Call the transform method
    CSVRecord csvRecord = new StructuredRecordToCSVRecordTransformer().transform(record, sObjectName, 1);

    // Verify the results
    Assert.assertEquals(3, csvRecord.getColumnNames().size());
    Assert.assertEquals(3, csvRecord.getValues().size());
    Assert.assertEquals("Id", csvRecord.getColumnNames().get(0));
    // Body Field value will be replaced with record number concatenated with file name.
    Assert.assertEquals("#1_attachment.pdf", csvRecord.getValues().get(2));
  }

  @Test
  public void testTransformWithoutAttachment() {
    Schema schema = Schema.recordOf("Schema",
                                    Schema.Field.of("Id", Schema.of(Schema.Type.INT)),
                                    Schema.Field.of("Name", Schema.of(Schema.Type.STRING)),
                                    Schema.Field.of("Body", Schema.of(Schema.Type.STRING)));
    StructuredRecord.Builder builder = StructuredRecord.builder(schema);
    StructuredRecord record = builder.set("Id", 1)
      .set("Name", "attachment.pdf").set("Body", "normal value").build();
    FileUploadSobject sObjectName = null;
    // Call the transform method
    CSVRecord csvRecord = new StructuredRecordToCSVRecordTransformer().transform(record, sObjectName, 1);

    // Verify the results
    Assert.assertEquals(3, csvRecord.getColumnNames().size());
    Assert.assertEquals(3, csvRecord.getValues().size());
    Assert.assertEquals("Id", csvRecord.getColumnNames().get(0));
    Assert.assertEquals("normal value", csvRecord.getValues().get(2));
  }

  @Test
  public void testGetSchemaWithFieldsLegacyMappingDisabled() {
    String opportunity = "Opportunity";
    List<SObjectDescriptor.FieldDescriptor> fieldDescriptors = Arrays.asList(
      new SObjectDescriptor.FieldDescriptor(Collections.singletonList("Amount"), null, SalesforceFunctionType.NONE),
      new SObjectDescriptor.FieldDescriptor(Collections.singletonList("Percent"), null, SalesforceFunctionType.NONE),
      new SObjectDescriptor.FieldDescriptor(Collections.singletonList("Rate"), null, SalesforceFunctionType.NONE),
      new SObjectDescriptor.FieldDescriptor(Collections.singletonList("FormulaAmt"), null, SalesforceFunctionType.NONE),
      new SObjectDescriptor.FieldDescriptor(Collections.singletonList("Amount"), "SumAmt",
                                            SalesforceFunctionType.NUMERIC));
    SObjectDescriptor descriptor = new SObjectDescriptor(opportunity, fieldDescriptors, Collections.emptyList());

    Map<String, Field> fields = new LinkedHashMap<>();
    fields.put("Amount", getNumericField("Amount", FieldType.currency, 18, 2, true));
    fields.put("Percent", getNumericField("Percent", FieldType.percent, 18, 4, true));
    fields.put("Rate", getNumericField("Rate", FieldType._double, 18, 12, true));
    fields.put("FormulaAmt", getNumericField("FormulaAmt", FieldType.currency, 0, 0, true));
    SObjectsDescribeResult describeResult = SObjectsDescribeResult.of(ImmutableMap.of(opportunity, fields));

    Schema legacySchema = SalesforceSchemaUtil.getSchemaWithFields(descriptor, describeResult, true, true);
    Assert.assertEquals(Schema.nullableOf(Schema.of(Schema.Type.DOUBLE)),
                        legacySchema.getField("Amount").getSchema());

    Schema exactSchema = SalesforceSchemaUtil.getSchemaWithFields(descriptor, describeResult, true, false);
    Assert.assertEquals(Schema.nullableOf(Schema.decimalOf(18, 2)),
                        exactSchema.getField("Amount").getSchema());
    Assert.assertEquals(Schema.nullableOf(Schema.decimalOf(18, 4)),
                        exactSchema.getField("Percent").getSchema());
    Assert.assertEquals(Schema.nullableOf(Schema.decimalOf(18, 12)),
                        exactSchema.getField("Rate").getSchema());
    // precision=0, scale=0 formula field falls back to DOUBLE to avoid fractional truncation
    Assert.assertEquals(Schema.nullableOf(Schema.of(Schema.Type.DOUBLE)),
                        exactSchema.getField("FormulaAmt").getSchema());
    // SUM(Amount) preserves DECIMAL instead of crashing on physical BYTES
    Assert.assertEquals(Schema.nullableOf(Schema.decimalOf(18, 2)),
                        exactSchema.getField("SumAmt").getSchema());
    new org.apache.avro.Schema.Parser().parse(exactSchema.toString());
  }

  @Test
  public void testValidateDecimalFieldSchemaAcceptedWhileRawBytesRejected() {
    Schema validDecimalSchema = Schema.recordOf(
      "schema",
      Schema.Field.of("Amount", Schema.nullableOf(Schema.decimalOf(18, 2))),
      Schema.Field.of("HighScale", Schema.decimalOf(18, 12)));
    MockFailureCollector validCollector = new MockFailureCollector();
    SalesforceSchemaUtil.validateFieldSchemas(validDecimalSchema, validCollector);
    Assert.assertEquals(0, validCollector.getValidationFailures().size());

    Schema rawBytesSchema = Schema.recordOf("schema", Schema.Field.of("RawBytes", Schema.of(Schema.Type.BYTES)));
    MockFailureCollector invalidCollector = new MockFailureCollector();
    SalesforceSchemaUtil.validateFieldSchemas(rawBytesSchema, invalidCollector);
    Assert.assertEquals(1, invalidCollector.getValidationFailures().size());
  }

  private Field getNumericField(String name, FieldType type, int precision, int scale, boolean isNillable) {
    Field field = getFieldWithType(name, type, isNillable);
    field.setPrecision(precision);
    field.setScale(scale);
    return field;
  }
}
