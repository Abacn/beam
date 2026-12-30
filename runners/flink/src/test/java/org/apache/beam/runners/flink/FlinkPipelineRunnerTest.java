/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.runners.flink;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.core.Is.is;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import org.apache.beam.model.jobmanagement.v1.JobApi;
import org.apache.beam.runners.core.metrics.MetricsContainerStepMap;
import org.apache.beam.runners.flink.metrics.FlinkMetricContainer;
import org.apache.beam.runners.flink.metrics.MetricsAccumulator;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.util.JsonFormat;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Unit tests for {@link FlinkPipelineRunner}. */
public class FlinkPipelineRunnerTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testWriteMetricsToFile() throws Exception {
    FileSystems.setDefaultPipelineOptions(PipelineOptionsFactory.create());
    MetricsContainerStepMap metricsMap = new MetricsContainerStepMap();
    metricsMap.getContainer("step1").getCounter(MetricName.named("ns", "my_counter")).inc(42L);
    MetricsAccumulator accumulator = new MetricsAccumulator();
    accumulator.add(metricsMap);
    FlinkPortableRunnerResult result =
        new FlinkPortableRunnerResult(
            Collections.singletonMap(
                FlinkMetricContainer.ACCUMULATOR_NAME, accumulator.getLocalValue()),
            100L);

    File outputFile = new File(temporaryFolder.getRoot(), "metrics.json");
    FlinkPipelineRunner.writeMetricsToFile(outputFile.getAbsolutePath(), result);

    String json = new String(Files.readAllBytes(outputFile.toPath()), StandardCharsets.UTF_8);
    JobApi.GetJobMetricsResponse.Builder parsed = JobApi.GetJobMetricsResponse.newBuilder();
    JsonFormat.parser().merge(json, parsed);
    assertThat(parsed.getMetrics().getAttemptedList(), hasSize(1));
    assertThat(parsed.getMetrics().getAttempted(0).getLabelsMap().get("NAME"), is("my_counter"));
  }
}
