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
package org.apache.geode.kafka.converter;

import static org.apache.geode.kafka.converter.JsonPdxConverter.ADD_TYPE_ANNOTATION_TO_JSON;
import static org.apache.geode.kafka.converter.JsonPdxConverter.JSON_TYPE_ANNOTATION;
import static org.hamcrest.CoreMatchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.IntStream;

import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.junit.Before;
import org.junit.Test;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.CacheFactory;
import org.apache.geode.pdx.JSONFormatter;
import org.apache.geode.pdx.PdxInstance;

public class JsonPdxConverterTest {
  private JsonPdxConverter spyConverter;
  PdxInstance mockPdxInstance;
  private final String className = "className";
  private final String jsonWithoutTypeAnnotation = "{\"name\" : \"test\"}";
  private final String jsonWithTypeAnnotation =
      "{" + JSON_TYPE_ANNOTATION + " : \"" + className + "\",\"name\" : \"test\"}";

  @Before
  public void setUp() {
    spyConverter = spy(new JsonPdxConverter());
    mockPdxInstance = mock(PdxInstance.class);
    when(mockPdxInstance.getClassName()).thenReturn(className);
  }

  @Test
  public void configurePopulatesInternalConfiguration() {
    Map<String, String> map = new HashMap<>();
    IntStream.range(0, 10).forEach(i -> map.put("key" + i, "value" + i));
    spyConverter.configure(map, false);

    assertThat(spyConverter.getInternalConfig(), is(map));
  }

  @Test
  public void fromConnectDataAddsTypeAnnotationWhenConfigurationIsSetAndJsonDoesNotAlreadyContainAnnotation() {
    byte[] jsonBytes = jsonWithoutTypeAnnotation.getBytes();

    doReturn(jsonBytes).when(spyConverter).getJsonBytes(mockPdxInstance);
    doReturn(true).when(spyConverter).shouldAddTypeAnnotation();

    byte[] expectedOutputJsonBytes = jsonWithTypeAnnotation.getBytes();

    assertThat(spyConverter.fromConnectData(null, null, mockPdxInstance),
        is(expectedOutputJsonBytes));
  }

  @Test
  public void fromConnectDataDoesNotAddTypeAnnotationWhenConfigurationIsSetAndJsonAlreadyContainsAnnotation() {
    byte[] jsonBytes = jsonWithTypeAnnotation.getBytes();

    doReturn(jsonBytes).when(spyConverter).getJsonBytes(mockPdxInstance);
    doReturn(true).when(spyConverter).shouldAddTypeAnnotation();

    assertThat(spyConverter.fromConnectData(null, null, mockPdxInstance), is(jsonBytes));
  }

  @Test
  public void fromConnectDataDoesNotAddTypeAnnotationWhenConfigurationIsNotSet() {
    byte[] jsonBytes = jsonWithoutTypeAnnotation.getBytes();

    doReturn(jsonBytes).when(spyConverter).getJsonBytes(mockPdxInstance);
    doReturn(false).when(spyConverter).shouldAddTypeAnnotation();

    assertThat(spyConverter.fromConnectData(null, null, mockPdxInstance), is(jsonBytes));
  }

  @Test
  public void fromConnectDataReturnsNullForTombstone() {
    assertNull(spyConverter.fromConnectData("topic", null, null));
  }

  @Test
  public void fromConnectDataRejectsNonPdxValuesWithConnectDataException() {
    try {
      spyConverter.fromConnectData("topic", null, "not a PDX value");
      fail("Expected DataException");
    } catch (DataException expected) {
      assertThat(expected.getMessage().contains("PdxInstance"), is(true));
    }
  }

  @Test
  public void toConnectDataReturnsNullSchemaAndValueForTombstoneBytes() {
    assertEquals(new SchemaAndValue(null, null),
        spyConverter.toConnectData("topic", null));
  }

  @Test
  public void toConnectDataTreatsLiteralJsonNullAsNullValue() {
    assertEquals(new SchemaAndValue(null, null),
        spyConverter.toConnectData("topic", "null".getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  public void toConnectDataTreatsJsonWhitespaceAroundLiteralNullAsNullValue() {
    assertEquals(new SchemaAndValue(null, null), spyConverter.toConnectData("topic",
        "  \t\r\n null \r\n\t ".getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  public void toConnectDataRejectsControlCharactersAroundLiteralNull() {
    String[] malformedValues = {"\fnull", "\u0000null", "null\u000b"};

    for (String malformedValue : malformedValues) {
      try {
        spyConverter.toConnectData("topic", malformedValue.getBytes(StandardCharsets.UTF_8));
        fail("Expected DataException for malformed JSON value");
      } catch (DataException expected) {
        assertThat(expected.getMessage(), is("Unable to parse JSON value"));
      }
    }
  }

  @Test
  public void toConnectDataRejectsMalformedJsonWithDataException() {
    try {
      spyConverter.toConnectData("topic", "{invalid".getBytes(StandardCharsets.UTF_8));
      fail("Expected DataException");
    } catch (DataException expected) {
      assertThat(expected.getMessage(), is("Unable to parse JSON value"));
    }
  }

  @Test
  public void configureAcceptsBooleanTypeAnnotationSettingAndPdxRoundTripsWithAnnotation() {
    Map<String, Object> config = new HashMap<>();
    config.put(ADD_TYPE_ANNOTATION_TO_JSON, Boolean.TRUE);
    spyConverter.configure(config, false);

    try (Cache cache = new CacheFactory().set("locators", "").set("mcast-port", "0").create()) {
      PdxInstance original =
          JSONFormatter.fromJSON("{\"name\":\"test\"}".getBytes(StandardCharsets.UTF_8));
      byte[] json = spyConverter.fromConnectData("topic", null, original);

      assertThat(new String(json, StandardCharsets.UTF_8).contains(JSON_TYPE_ANNOTATION), is(true));
      PdxInstance roundTripped = (PdxInstance) spyConverter.toConnectData("topic", json).value();
      assertEquals("test", roundTripped.getField("name"));
      assertEquals(original.getClassName(), roundTripped.getField("@type"));
    }
  }

  @Test
  public void pdxRoundTripsWithoutTypeAnnotation() {
    spyConverter.configure(new HashMap<String, Object>(), false);
    try (Cache cache = new CacheFactory().set("locators", "").set("mcast-port", "0").create()) {
      PdxInstance original =
          JSONFormatter.fromJSON("{\"name\":\"test\"}".getBytes(StandardCharsets.UTF_8));

      byte[] json = spyConverter.fromConnectData("topic", null, original);

      assertThat(new String(json, StandardCharsets.UTF_8).contains(JSON_TYPE_ANNOTATION),
          is(false));
      assertEquals(original, spyConverter.toConnectData("topic", json).value());
    }
  }
}
