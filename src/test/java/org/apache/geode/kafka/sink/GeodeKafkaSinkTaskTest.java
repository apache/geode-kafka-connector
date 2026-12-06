/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */
package org.apache.geode.kafka.sink;

import static org.apache.geode.kafka.utils.GeodeConfigurationConstants.LOCATORS;
import static org.apache.geode.kafka.utils.GeodeConfigurationConstants.TASK_ID;
import static org.apache.geode.kafka.utils.GeodeSinkConfigurationConstants.NULL_VALUES_BEHAVIOR;
import static org.apache.geode.kafka.utils.GeodeSinkConfigurationConstants.TOPIC_TO_REGION_BINDINGS;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.Test;

import org.apache.geode.cache.Region;

public class GeodeKafkaSinkTaskTest {

  private HashMap<String, String> createTestSinkProps() {
    HashMap<String, String> props = new HashMap<>();
    props.put(TOPIC_TO_REGION_BINDINGS, "[topic:region]");
    props.put(TASK_ID, "0");
    props.put(NULL_VALUES_BEHAVIOR, "REMOVE");
    props.put(LOCATORS, "localhost[10334]");
    return props;
  }

  @Test
  public void putRecordsAddsToRegionBatchRecords() {
    GeodeKafkaSinkTask task = new GeodeKafkaSinkTask();
    HashMap<String, String> props = createTestSinkProps();

    SinkRecord topicRecord = mock(SinkRecord.class);
    when(topicRecord.topic()).thenReturn("topic");
    when(topicRecord.value()).thenReturn("value");
    when(topicRecord.key()).thenReturn("key");

    List<SinkRecord> records = new ArrayList<>();
    records.add(topicRecord);

    HashMap<String, Region<Object, Object>> regionNameToRegion = new HashMap<>();
    GeodeSinkConnectorConfig geodeSinkConnectorConfig = new GeodeSinkConnectorConfig(props);
    HashMap<String, BatchRecords> batchRecordsMap = new HashMap<>();
    BatchRecords batchRecords = mock(BatchRecords.class);
    batchRecordsMap.put("region", batchRecords);
    task.configure(geodeSinkConnectorConfig);
    task.setRegionNameToRegion(regionNameToRegion);

    task.put(records, batchRecordsMap);
    assertTrue(batchRecordsMap.containsKey("region"));
    verify(batchRecords, times(1)).addUpdateOperation(topicRecord, true);
  }

  @Test
  public void newBatchRecordsAreCreatedIfOneDoesntExist() {
    GeodeKafkaSinkTask task = new GeodeKafkaSinkTask();
    HashMap<String, String> props = createTestSinkProps();

    SinkRecord topicRecord = mock(SinkRecord.class);
    when(topicRecord.topic()).thenReturn("topic");
    when(topicRecord.value()).thenReturn("value");
    when(topicRecord.key()).thenReturn("key");

    List<SinkRecord> records = new ArrayList<>();
    records.add(topicRecord);

    HashMap<String, Region<Object, Object>> regionNameToRegion = new HashMap<>();
    GeodeSinkConnectorConfig geodeSinkConnectorConfig = new GeodeSinkConnectorConfig(props);
    HashMap<String, BatchRecords> batchRecordsMap = new HashMap<>();
    task.configure(geodeSinkConnectorConfig);
    task.setRegionNameToRegion(regionNameToRegion);

    task.put(records, batchRecordsMap);
    assertNotNull(batchRecordsMap.get("region"));
  }

  @Test
  public void nullValueWithRemoveBehaviorQueuesARegionRemoval() {
    GeodeKafkaSinkTask task = new GeodeKafkaSinkTask();
    HashMap<String, String> props = createTestSinkProps();
    SinkRecord tombstone = mock(SinkRecord.class);
    when(tombstone.topic()).thenReturn("topic");
    when(tombstone.value()).thenReturn(null);
    when(tombstone.key()).thenReturn("key");
    HashMap<String, BatchRecords> batches = new HashMap<>();
    BatchRecords batch = mock(BatchRecords.class);
    batches.put("region", batch);
    task.configure(new GeodeSinkConnectorConfig(props));
    task.setRegionNameToRegion(new HashMap<>());

    task.put(java.util.Collections.singletonList(tombstone), batches);

    verify(batch, times(1)).addRemoveOperation(tombstone);
  }

  @Test
  public void nullValueWithAddBehaviorQueuesANullUpdateAndDoesNotRemove() {
    GeodeKafkaSinkTask task = new GeodeKafkaSinkTask();
    HashMap<String, String> props = createTestSinkProps();
    props.put(NULL_VALUES_BEHAVIOR, "ADD");
    SinkRecord nullUpdate = mock(SinkRecord.class);
    when(nullUpdate.topic()).thenReturn("topic");
    when(nullUpdate.value()).thenReturn(null);
    when(nullUpdate.key()).thenReturn("key");
    HashMap<String, BatchRecords> batches = new HashMap<>();
    BatchRecords batch = mock(BatchRecords.class);
    batches.put("region", batch);
    task.configure(new GeodeSinkConnectorConfig(props));
    task.setRegionNameToRegion(new HashMap<>());

    task.put(java.util.Collections.singletonList(nullUpdate), batches);

    verify(batch, times(1)).addUpdateOperation(nullUpdate, false);
  }
}
