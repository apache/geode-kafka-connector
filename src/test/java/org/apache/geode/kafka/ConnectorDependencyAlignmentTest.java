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
package org.apache.geode.kafka;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Paths;
import java.util.jar.JarFile;
import java.util.jar.Manifest;

import org.apache.logging.log4j.core.Appender;
import org.junit.Test;

import org.apache.geode.cache.Region;
import org.apache.geode.cache.query.cq.internal.CqQueryImpl;
import org.apache.geode.kafka.sink.GeodeKafkaSink;
import org.apache.geode.kafka.source.GeodeKafkaSource;
import org.apache.geode.test.dunit.rules.ClusterStartupRule;

public class ConnectorDependencyAlignmentTest {

  private static String readManifestVersion(Class<?> cls) throws IOException, URISyntaxException {
    URL location = cls.getProtectionDomain().getCodeSource().getLocation();
    try (JarFile jar = new JarFile(Paths.get(location.toURI()).toFile())) {
      Manifest manifest = jar.getManifest();
      return manifest == null ? null : manifest.getMainAttributes().getValue("Version");
    }
  }

  private static String codeSourceLocation(Class<?> cls) throws URISyntaxException {
    return cls.getProtectionDomain().getCodeSource().getLocation().toURI().toString();
  }

  static void assertAlignedModuleVersions(String coreLocation, String coreVersion,
      String cqLocation, String cqVersion, String dunitLocation, String dunitVersion) {
    assertNotEquals("Geode core JAR location must differ from Geode CQ JAR location",
        coreLocation, cqLocation);
    assertNotEquals("Geode dunit JAR location must differ from Geode core JAR location",
        dunitLocation, coreLocation);
    assertNotEquals("Geode dunit JAR location must differ from Geode CQ JAR location",
        dunitLocation, cqLocation);
    assertEquals("Geode core version", "1.15.6", coreVersion);
    assertEquals("Geode CQ version", "1.15.6", cqVersion);
    assertEquals("Geode dunit version", "1.15.6", dunitVersion);
  }

  @Test
  public void geodeRuntimeModulesAndConnectorPluginsLoadWithAlignedVersions()
      throws IOException, URISyntaxException {
    String coreLocation = codeSourceLocation(Region.class);
    String cqLocation = codeSourceLocation(CqQueryImpl.class);
    String dunitLocation = codeSourceLocation(ClusterStartupRule.class);
    String coreVersion = readManifestVersion(Region.class);
    String cqVersion = readManifestVersion(CqQueryImpl.class);
    String dunitVersion = readManifestVersion(ClusterStartupRule.class);
    assertAlignedModuleVersions(coreLocation, coreVersion, cqLocation, cqVersion,
        dunitLocation, dunitVersion);
    assertEquals("2.25.5", Appender.class.getPackage().getImplementationVersion());

    GeodeKafkaSource source = new GeodeKafkaSource();
    GeodeKafkaSink sink = new GeodeKafkaSink();
    Version version = new Version();

    assertNotNull(source.config());
    assertNotNull(sink.config());
    assertNotNull(version);
    assertEquals(Version.getVersion(), source.version());
    assertEquals(Version.getVersion(), sink.version());
  }

  @Test
  public void mismatchedCoreAndCqVersionsFailClearly() {
    try {
      assertAlignedModuleVersions("file:/geode-core-1.15.6.jar", "1.15.6",
          "file:/geode-cq-1.15.6.jar", "1.15.5", "file:/geode-dunit-1.15.6.jar",
          "1.15.6");
    } catch (AssertionError error) {
      assertTrue(error.getMessage().contains("Geode CQ version"));
      return;
    }
    throw new AssertionError("Expected mismatched Geode core and CQ versions to fail");
  }

  @Test
  public void duplicateCoreAndCqLocationsFailClearly() {
    try {
      assertAlignedModuleVersions("file:/geode-core-1.15.6.jar", "1.15.6",
          "file:/geode-core-1.15.6.jar", "1.15.6", "file:/geode-dunit-1.15.6.jar",
          "1.15.6");
    } catch (AssertionError error) {
      assertTrue(error.getMessage().contains("Geode core JAR location"));
      return;
    }
    throw new AssertionError("Expected duplicate Geode core and CQ locations to fail");
  }
}
