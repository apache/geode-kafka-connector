#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License
# is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
# or implied. See the License for the specific language governing permissions and limitations under
# the License.

set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: $0 <package-lib-dir> [standalone-assembly.jar]" >&2
  exit 2
fi

lib_dir=$1
if [[ ! -d "$lib_dir" ]]; then
  echo "Package lib directory not found: $lib_dir" >&2
  exit 2
fi

for artifact in geode-core geode-cq geode-common geode-logging geode-membership geode-serialization geode-tcp-server geode-unsafe; do
  jar_path="${lib_dir}/${artifact}-1.15.6.jar"
  if [[ ! -f "$jar_path" ]]; then
    echo "Expected aligned JAR missing: $jar_path" >&2
    exit 1
  fi
done

geode_jars=$(find "$lib_dir" -maxdepth 1 -name 'geode-*.jar')
mismatched_geode_jars=$(find "$lib_dir" -maxdepth 1 -name 'geode-*.jar' ! -name '*-1.15.6.jar')
if [[ -n "$mismatched_geode_jars" ]]; then
  echo "Found mismatched or duplicate Geode JAR version in $lib_dir:" >&2
  printf '%s\n' "$geode_jars" >&2
  exit 1
fi

if [[ ! -f "${lib_dir}/log4j-core-2.25.5.jar" || ! -f "${lib_dir}/log4j-api-2.25.5.jar" ]]; then
  echo "Expected Log4j 2.25.5 JARs missing in $lib_dir" >&2
  exit 1
fi

if [[ $# -eq 2 ]]; then
  assembly_jar=$2
  if [[ ! -f "$assembly_jar" ]]; then
    echo "Standalone assembly not found: $assembly_jar" >&2
    exit 2
  fi
  entries=$(jar tf "$assembly_jar")
  if [[ $'\n'"$entries"$'\n' != *$'\n''org/apache/geode/kafka/source/GeodeKafkaSource.class'$'\n'* ]]; then
    echo "GeodeKafkaSource is missing from standalone assembly" >&2
    exit 1
  fi
  if [[ $'\n'"$entries"$'\n' != *$'\n''org/apache/geode/kafka/sink/GeodeKafkaSink.class'$'\n'* ]]; then
    echo "GeodeKafkaSink is missing from standalone assembly" >&2
    exit 1
  fi
  echo "Verified aligned Geode 1.15.6, Log4j 2.25.5, and connector classes in $assembly_jar."
else
  echo "Verified aligned Geode 1.15.6 and Log4j 2.25.5 JARs in $lib_dir (pass [standalone-assembly.jar] to also verify connector classes)."
fi
