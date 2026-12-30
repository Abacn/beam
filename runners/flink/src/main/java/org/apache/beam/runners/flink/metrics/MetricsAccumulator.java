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
package org.apache.beam.runners.flink.metrics;

import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.BOUNDED_TRIE_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.DISTRIBUTION_INT64_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.HISTOGRAM_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.LATEST_INT64_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.SET_STRING_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.SUM_INT64_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeBoundedTrie;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Counter;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Distribution;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Gauge;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Histogram;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeStringSet;

import com.google.common.base.Strings;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.model.jobmanagement.v1.JobApi;
import org.apache.beam.model.pipeline.v1.MetricsApi.MonitoringInfo;
import org.apache.beam.runners.core.metrics.BoundedTrieData;
import org.apache.beam.runners.core.metrics.DistributionData;
import org.apache.beam.runners.core.metrics.GaugeData;
import org.apache.beam.runners.core.metrics.MetricsContainerImpl;
import org.apache.beam.runners.core.metrics.MetricsContainerStepMap;
import org.apache.beam.runners.core.metrics.MonitoringInfoConstants;
import org.apache.beam.runners.core.metrics.MonitoringInfoMetricName;
import org.apache.beam.runners.core.metrics.StringSetData;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.util.HistogramData;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.util.JsonFormat;
import org.apache.flink.api.common.accumulators.Accumulator;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Accumulator of {@link MetricsContainerStepMap}. This accumulator will only be reported to Flink
 * when the job ends. This avoids the runtime overhead for accumulators which are continuously sent
 * to the job manager.
 *
 * <p>The result value returned by {@link #getLocalValue()} is a JSON-encoded {@link
 * JobApi.GetJobMetricsResponse} {@link String} rather than a {@link MetricsContainerStepMap}
 * instance. Returning a standard JDK type ensures Flink clients that deserialize {@code JobResult}
 * accumulators with the system classloader (such as Flink Application Mode CLI clients on YARN /
 * Dataproc without Beam JARs on the client classpath) do not fail with {@link
 * ClassNotFoundException}, while preserving the exact string representation expected by Flink's
 * REST API ({@code StringifiedAccumulatorResult}).
 */
public class MetricsAccumulator implements Accumulator<MetricsContainerStepMap, String> {
  private static final Logger LOG = LoggerFactory.getLogger(MetricsAccumulator.class);

  private MetricsContainerStepMap metricsContainers = new MetricsContainerStepMap();

  @Override
  public void add(MetricsContainerStepMap value) {
    metricsContainers.updateAll(value);
  }

  @Override
  public String getLocalValue() {
    return metricsContainers.toString();
  }

  @Override
  public void resetLocal() {
    this.metricsContainers = new MetricsContainerStepMap();
  }

  @Override
  public void merge(Accumulator<MetricsContainerStepMap, String> other) {
    if (other instanceof MetricsAccumulator) {
      this.add(((MetricsAccumulator) other).metricsContainers);
    } else {
      String otherJson = other.getLocalValue();
      if (!Strings.isNullOrEmpty(otherJson)) {
        this.add(fromJson(otherJson));
      }
    }
  }

  @Override
  @SuppressWarnings("ReturnValueIgnored")
  public Accumulator<MetricsContainerStepMap, String> clone() {
    try {
      super.clone();
    } catch (CloneNotSupportedException ignored) {
      // Ignore CloneNotSupportedException
    }
    MetricsAccumulator metricsAccumulator = new MetricsAccumulator();
    metricsAccumulator.add(this.metricsContainers);
    return metricsAccumulator;
  }

  /**
   * Converts a Flink accumulator result value (either a JSON {@link String} produced by {@link
   * #getLocalValue()} or a legacy {@link MetricsContainerStepMap}) into a {@link
   * MetricsContainerStepMap}.
   */
  public static @Nullable MetricsContainerStepMap toMetricsContainerStepMap(
      @Nullable Object accumulatorValue) {
    if (accumulatorValue == null) {
      return null;
    }
    if (accumulatorValue instanceof MetricsContainerStepMap) {
      return (MetricsContainerStepMap) accumulatorValue;
    }
    if (accumulatorValue instanceof String) {
      return fromJson((String) accumulatorValue);
    }
    throw new IllegalArgumentException(
        "Unexpected metrics accumulator value type: " + accumulatorValue.getClass().getName());
  }

  /** Parses a JSON-encoded {@link JobApi.GetJobMetricsResponse}. */
  public static JobApi.GetJobMetricsResponse parseMetricsResponse(String json) {
    JobApi.GetJobMetricsResponse.Builder responseBuilder =
        JobApi.GetJobMetricsResponse.newBuilder();
    if (!Strings.isNullOrEmpty(json)) {
      try {
        JsonFormat.parser().merge(json, responseBuilder);
      } catch (InvalidProtocolBufferException e) {
        throw new IllegalArgumentException("Failed to parse metrics accumulator JSON", e);
      }
    }
    return responseBuilder.build();
  }

  /**
   * Reconstructs a {@link MetricsContainerStepMap} from JSON-encoded {@link
   * JobApi.GetJobMetricsResponse}.
   */
  public static MetricsContainerStepMap fromJson(String json) {
    JobApi.GetJobMetricsResponse response = parseMetricsResponse(json);
    MetricsContainerStepMap stepMap = new MetricsContainerStepMap();
    for (MonitoringInfo mi : response.getMetrics().getAttemptedList()) {
      addMonitoringInfo(stepMap, mi);
    }
    return stepMap;
  }

  private static void addMonitoringInfo(MetricsContainerStepMap stepMap, MonitoringInfo mi) {
    Map<String, String> labels = mi.getLabelsMap();
    String stepName = labels.get(MonitoringInfoConstants.Labels.PTRANSFORM);
    MetricName metricName = extractMetricName(mi, stepName);
    MetricsContainerImpl container =
        stepName != null ? stepMap.getContainer(stepName) : stepMap.getUnboundContainer();
    ByteString payload = mi.getPayload();

    switch (mi.getType()) {
      case SUM_INT64_TYPE:
        if (!payload.isEmpty()) {
          container.getCounter(metricName).inc(decodeInt64Counter(payload));
        }
        break;
      case DISTRIBUTION_INT64_TYPE:
        if (!payload.isEmpty()) {
          DistributionData data = decodeInt64Distribution(payload);
          container
              .getDistribution(metricName)
              .update(data.sum(), data.count(), data.min(), data.max());
        }
        break;
      case LATEST_INT64_TYPE:
        if (!payload.isEmpty()) {
          GaugeData data = decodeInt64Gauge(payload);
          container.getGauge(metricName).set(data.value());
        }
        break;
      case SET_STRING_TYPE:
        if (!payload.isEmpty()) {
          StringSetData data = decodeStringSet(payload);
          container.getStringSet(metricName).add(data.stringSet().toArray(new String[0]));
        }
        break;
      case BOUNDED_TRIE_TYPE:
        BoundedTrieData trieData = decodeBoundedTrie(payload);
        container.getBoundedTrie(metricName).update(trieData);
        break;
      case HISTOGRAM_TYPE:
        if (!payload.isEmpty()) {
          HistogramData histogramData = decodeInt64Histogram(payload);
          container.getHistogram(metricName, histogramData.getBucketType()).update(histogramData);
        }
        break;
      default:
        LOG.warn("Unsupported metric type {}", mi.getType());
    }
  }

  private static MetricName extractMetricName(MonitoringInfo mi, @Nullable String stepName) {
    Map<String, String> labels = mi.getLabelsMap();
    String namespace = labels.get(MonitoringInfoConstants.Labels.NAMESPACE);
    String name = labels.get(MonitoringInfoConstants.Labels.NAME);
    if (isUserMetricUrn(mi.getUrn())
        && namespace != null
        && !namespace.isEmpty()
        && name != null
        && !name.isEmpty()
        && stepName != null) {
      if (labels.size() == 3) {
        return MetricName.named(namespace, name);
      }
      Map<String, String> extraLabels = new HashMap<>();
      for (Map.Entry<String, String> entry : labels.entrySet()) {
        String key = entry.getKey();
        if (!MonitoringInfoConstants.Labels.NAMESPACE.equals(key)
            && !MonitoringInfoConstants.Labels.NAME.equals(key)
            && !MonitoringInfoConstants.Labels.PTRANSFORM.equals(key)) {
          extraLabels.put(key, entry.getValue());
        }
      }
      return extraLabels.isEmpty()
          ? MetricName.named(namespace, name)
          : MetricName.named(namespace, name, extraLabels);
    }
    return MonitoringInfoMetricName.of(mi);
  }

  private static boolean isUserMetricUrn(String urn) {
    return MonitoringInfoConstants.Urns.USER_SUM_INT64.equals(urn)
        || MonitoringInfoConstants.Urns.USER_DISTRIBUTION_INT64.equals(urn)
        || MonitoringInfoConstants.Urns.USER_LATEST_INT64.equals(urn)
        || MonitoringInfoConstants.Urns.USER_SET_STRING.equals(urn)
        || MonitoringInfoConstants.Urns.USER_BOUNDED_TRIE.equals(urn)
        || MonitoringInfoConstants.Urns.USER_HISTOGRAM.equals(urn);
  }
}
