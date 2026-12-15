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
package org.apache.beam.sdk.io.jms;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.io.common.IOITHelper;
import org.apache.beam.sdk.options.ApplicationNameOptions;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.ExperimentalOptions;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PortablePipelineOptions;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Integration tests experimentally exercising the three {@code #41013} checkpoint issues in {@link
 * JmsIO} on {@code PrismRunner} against an external ActiveMQ Classic broker (e.g., started via
 * podman or docker).
 *
 * <p>Example:
 *
 * <pre>
 * ./gradlew :sdks:java:io:jms:integrationTest \
 *   -DintegrationTestRunner=prism \
 *   -DintegrationTestPipelineOptions='[
 *     "--runner=PrismRunner",
 *     "--experiments=beam_fn_api",
 *     "--defaultEnvironmentType=LOOPBACK",
 *     "--prismLocation=/path/to/prism",
 *     "--enableWebUI=false",
 *     "--idleShutdownTimeout=5s",
 *     "--prismLogLevel=warn",
 *     "--jmsBrokerUrl=tcp://localhost:61616"
 *   ]' \
 *   --tests org.apache.beam.sdk.io.jms.JmsIOCheckpointPrismIT
 * </pre>
 */
@RunWith(JUnit4.class)
public class JmsIOCheckpointPrismIT {

  private static final String JMS_LOGGER_NAME = "org.apache.beam.sdk.io.jms";
  private static final Map<String, Probe> PROBES = new ConcurrentHashMap<>();

  /** Pipeline options for connecting to an external ActiveMQ broker. */
  public interface Options extends JmsIOIT.JmsIOITOptions {
    @Description("Full JMS broker URL (e.g. tcp://localhost:61616)")
    @Default.String("tcp://localhost:61616")
    String getJmsBrokerUrl();

    void setJmsBrokerUrl(String url);

    @Description("JMS broker username")
    @Default.String("admin")
    String getJmsUsername();

    void setJmsUsername(String username);

    @Description("JMS broker password")
    @Default.String("admin")
    String getJmsPassword();

    void setJmsPassword(String password);
  }

  private static final Options BASE_OPTIONS = IOITHelper.readIOTestPipelineOptions(Options.class);

  private String probeId;
  private Probe probe;
  private final List<String> createdQueues = new ArrayList<>();

  @Before
  public void setUp() {
    probeId = UUID.randomUUID().toString();
    probe = new Probe();
    PROBES.put(probeId, probe);
    ensureLogHandlerAttached(probe);
  }

  @After
  public void tearDown() {
    detachLogHandler(probe);
    PROBES.remove(probeId);
    for (String queue : createdQueues) {
      drainQueue(queue);
    }
    createdQueues.clear();
  }

  /**
   * Issue 1 ({@code UnboundedJmsSource.createReader} calling {@code finalizeCheckpoint}): on {@code
   * PrismRunner} (default {@code EnableSDFSplit=true}, 8-goroutine execution pool), 7 blocker
   * messages occupy 7/8 slots while {@code msg-1} blocks uncommitted in slot 8. After Prism splits
   * {@code msg-1}'s bundle and queues its residual {@code (source, cp1)}, we wait 61.5s for {@code
   * Read.UnboundedSourceAsSDFWrapperFn}'s 1-minute shared reader cache TTL to expire, then release
   * the 7 blockers. The residual misses the cache and invokes {@code createReader(options, cp1)},
   * which finds the still-live reader in {@code PendingCheckpoints.LIVE} and acknowledges {@code
   * msg-1} on ActiveMQ while bundle 1 is still uncommitted. Bundle 1 then throws and fails, leaving
   * {@code msg-1} permanently lost from ActiveMQ.
   */
  @Test
  public void testIssue1_createReaderFinalizesUncommittedCheckpointAfterCacheExpiry()
      throws Exception {
    String queue = newQueue("issue1-create-reader-cache-expiry");
    int numBlockers = 7;
    probe.blockersInProcess = new CountDownLatch(numBlockers);
    String[] payloads = new String[numBlockers + 1];
    payloads[0] = "msg-1";
    for (int i = 0; i < numBlockers; i++) {
      payloads[i + 1] = "blocker-" + (i + 1);
    }
    publishMessages(queue, payloads);

    Pipeline p = newStreamingPipeline(numBlockers + 1, false);
    p.apply(
            "ReadJms",
            JmsIO.<String>readMessage()
                .withConnectionFactoryProviderFn(
                    probingFactoryFn(probeId, syncNoPrefetchUrl(), false, false))
                .withUsername(BASE_OPTIONS.getJmsUsername())
                .withPassword(BASE_OPTIONS.getJmsPassword())
                .withQueue(queue)
                .withAcknowledgeMode(JmsIO.AcknowledgeMode.CLIENT_ACKNOWLEDGE)
                .withReceiveTimeout(Duration.millis(100))
                .withCloseTimeout(Duration.standardSeconds(30))
                .withCoder(StringUtf8Coder.of())
                .withMessageMapper(msg -> ((TextMessage) msg).getText()))
        .apply("HoldOrBlock", ParDo.of(new HoldMsg1AndBlockersFn(probeId)));

    PipelineResult result = p.run();
    try {
      boolean msg1Entered = probe.msg1InProcess.await(30, TimeUnit.SECONDS);
      boolean blockersEntered = probe.blockersInProcess.await(30, TimeUnit.SECONDS);
      boolean cp1Taken = probe.msg1CheckpointTaken.await(30, TimeUnit.SECONDS);
      boolean ackedEarlyBeforeRelease = false;
      if (msg1Entered && blockersEntered && cp1Taken) {
        // Wait past Read.UnboundedSourceAsSDFWrapperFn's 1-minute expireAfterWrite TTL.
        ackedEarlyBeforeRelease = probe.msg1Acked.await(62, TimeUnit.SECONDS);
        probe.releaseBlockers.countDown();
      } else {
        probe.releaseBlockers.countDown();
      }
      boolean ackedWhileUncommitted = probe.msg1Acked.await(20, TimeUnit.SECONDS);
      probe.msg1AboutToFail.await(5, TimeUnit.SECONDS);
      Thread.sleep(500);

      List<String> remaining = browseQueue(queue);
      dumpDiagnostics(
          "Issue 1 (createReader after 60s readerCache expiry; ackedEarly="
              + ackedEarlyBeforeRelease
              + ", blockersEntered="
              + blockersEntered
              + ", cp1Taken="
              + cp1Taken
              + ")",
          remaining);

      assertTrue("Expected msg-1 to enter processElement", msg1Entered);
      assertTrue("Expected all 7 blockers to enter processElement", blockersEntered);
      assertTrue("Expected msg-1 checkpoint to be taken via dynamic split", cp1Taken);
      assertTrue(
          "Expected msg-1 to be ACKed while bundle 1 was still uncommitted", ackedWhileUncommitted);
      assertTrue(
          "Expected msg-1 ACK stack to pass through UnboundedJmsSource.createReader; stacks="
              + probe.ackStacks,
          probe.ackStacks.stream()
              .anyMatch(
                  s -> s.startsWith("msg-1:") && s.contains("UnboundedJmsSource.createReader")));
      assertFalse(
          "Expected msg-1 to be lost from ActiveMQ despite bundle 1 failing; remaining="
              + remaining,
          remaining.contains("msg-1"));
    } finally {
      probe.releaseBlockers.countDown();
      cancelQuietly(result);
    }
  }

  /**
   * Issue 2a (cross-bundle {@code removeUpTo(sequence)} causing data loss on unmodified {@code
   * JmsIO.readMessage()} + {@code PrismRunner}): with default {@code EnableSDFSplit=true} and 1
   * split, bundle 1 reads {@code msg-1} on reader 1 and blocks uncommitted in a fused downstream
   * DoFn. Prism dynamically splits bundle 1 and immediately schedules its residual ({@code
   * ReturnResiduals}) before {@code PersistBundle}. Bundle 2 hits the JVM-shared {@code
   * cachedReaders} ({@code MemoizingPerInstantiationSerializableSupplier}), reuses reader 1 ({@code
   * connectionsCreated == 1}), reads {@code msg-2}, commits {@code cp2}, and finalizes {@code cp2}.
   * {@code PendingCheckpoints.removeUpTo()} acknowledges both uncommitted {@code msg-1} and {@code
   * msg-2}. Bundle 1 then throws and fails, leaving {@code msg-1} permanently lost from ActiveMQ.
   */
  @Test
  public void testIssue2a_crossBundleRemoveUpToDropsUncommittedMessageOnPrism() throws Exception {
    String queue = newQueue("issue2a-remove-up-to-uncommitted-loss");
    publishMessages(queue, "msg-1", "msg-2");

    Pipeline p = newStreamingPipeline(1, false);
    p.apply(
            "ReadJms",
            JmsIO.<String>readMessage()
                .withConnectionFactoryProviderFn(
                    probingFactoryFn(probeId, syncNoPrefetchUrl(), false, false))
                .withUsername(BASE_OPTIONS.getJmsUsername())
                .withPassword(BASE_OPTIONS.getJmsPassword())
                .withQueue(queue)
                .withAcknowledgeMode(JmsIO.AcknowledgeMode.CLIENT_ACKNOWLEDGE)
                .withReceiveTimeout(Duration.millis(100))
                .withCloseTimeout(Duration.standardSeconds(5))
                .withCoder(StringUtf8Coder.of())
                .withMessageMapper(msg -> ((TextMessage) msg).getText()))
        .apply("HoldAndFailMsg1", ParDo.of(new HoldAndFailMsg1Fn(probeId, true)));

    PipelineResult result = p.run();
    try {
      boolean msg1Entered = probe.msg1InProcess.await(30, TimeUnit.SECONDS);
      boolean ackedWhileUncommitted = probe.msg1Acked.await(15, TimeUnit.SECONDS);
      probe.msg1AboutToFail.await(5, TimeUnit.SECONDS);
      Thread.sleep(500);

      List<String> remaining = browseQueue(queue);
      dumpDiagnostics("Issue 2a (Prism dynamic split + reused reader + removeUpTo)", remaining);

      assertTrue("Expected msg-1 to enter processElement", msg1Entered);
      assertTrue(
          "Expected msg-1 to be ACKed while bundle 1 was still uncommitted", ackedWhileUncommitted);
      assertEquals(
          "Expected bundle 2 to reuse reader 1 (single JMS connection)",
          1,
          probe.connectionsCreated.get());
      assertTrue(
          "Expected msg-1 ACK via FinalizeBundleHandler (not createReader); stacks="
              + probe.ackStacks,
          probe.ackStacks.stream()
              .anyMatch(
                  s ->
                      s.startsWith("msg-1:")
                          && s.contains("FinalizeBundleHandler.finalizeBundle")));
      assertTrue(
          "Expected JmsCheckpointMark log showing earlier unfinalized checkpoint caught up",
          probe.logHandler.messages.stream()
              .anyMatch(m -> m.contains("earlier checkpoint(s) not finalized before")));
      assertFalse(
          "Expected msg-1 to be lost from ActiveMQ despite bundle 1 failing; remaining="
              + remaining,
          remaining.contains("msg-1"));
    } finally {
      cancelQuietly(result);
    }
  }

  /**
   * Issue 2b (delayed {@code FinalizeBundle} on {@code PrismRunner} with {@code
   * prism_disable_sdf_split}): bundle 1 commits {@code msg-1}, its finalize callback is paused
   * before entering {@code JmsCheckpointMark.finalizeCheckpoint()}, and bundle 2 commits and
   * finalizes {@code msg-2} on the same reused reader. {@code removeUpTo(sequence)} acknowledges
   * {@code msg-1} from bundle 2's finalize call while bundle 1's finalize callback is still paused.
   */
  @Test
  public void testIssue2b_crossBundleRemoveUpToCatchesUpDelayedFinalizeWhenSplitDisabled()
      throws Exception {
    String queue = newQueue("issue2b-remove-up-to-delayed-finalize");
    publishMessages(queue, "msg-1");

    UnboundedSource<String, ?> source =
        new ObservingUnboundedSource(
            JmsIO.<String>readMessage()
                .withConnectionFactoryProviderFn(
                    probingFactoryFn(probeId, syncNoPrefetchUrl(), false, false))
                .withUsername(BASE_OPTIONS.getJmsUsername())
                .withPassword(BASE_OPTIONS.getJmsPassword())
                .withQueue(queue)
                .withAcknowledgeMode(JmsIO.AcknowledgeMode.CLIENT_ACKNOWLEDGE)
                .withReceiveTimeout(Duration.millis(100))
                .withCloseTimeout(Duration.standardSeconds(5))
                .withCoder(StringUtf8Coder.of())
                .withMessageMapper(msg -> ((TextMessage) msg).getText())
                .createSource(),
            probeId,
            true);

    Pipeline p = newStreamingPipeline(1, true);
    p.apply("ReadJms", Read.from(source)).apply("Record", ParDo.of(new RecordFn(probeId)));

    PipelineResult result = p.run();
    try {
      assertTrue("Expected msg-1 to be processed", probe.msg1InProcess.await(30, TimeUnit.SECONDS));
      assertTrue(
          "Expected bundle 1 finalize callback to pause",
          probe.firstFinalizePaused.await(15, TimeUnit.SECONDS));
      publishMessages(queue, "msg-2");
      assertTrue("Expected msg-2 to be processed", probe.msg2InProcess.await(15, TimeUnit.SECONDS));
      boolean msg1AckedWhileFirstPaused = probe.msg1Acked.await(10, TimeUnit.SECONDS);
      probe.releaseFirstFinalize.countDown();
      Thread.sleep(500);

      List<String> remaining = browseQueue(queue);
      dumpDiagnostics("Issue 2b (Prism delayed finalize + prism_disable_sdf_split)", remaining);

      assertTrue(
          "Expected msg-1 to be ACKed by bundle 2 while bundle 1 finalize was still paused",
          msg1AckedWhileFirstPaused);
      assertTrue(
          "Expected JmsCheckpointMark log showing earlier unfinalized checkpoint caught up",
          probe.logHandler.messages.stream()
              .anyMatch(m -> m.contains("earlier checkpoint(s) not finalized before")));
    } finally {
      probe.releaseFirstFinalize.countDown();
      cancelQuietly(result);
    }
  }

  /**
   * Control for Issues 1 and 2a: with {@code prism_disable_sdf_split}, Prism does not dispatch a
   * dynamic-split residual before bundle 1 commits. When bundle 1 fails on {@code msg-1}, {@code
   * msg-1} is never acknowledged and remains in ActiveMQ.
   */
  @Test
  public void testControl_noPrematureAckWhenSdfSplitDisabled() throws Exception {
    String queue = newQueue("control-no-split");
    publishMessages(queue, "msg-1");

    Pipeline p = newStreamingPipeline(1, true);
    p.apply(
            "ReadJms",
            JmsIO.<String>readMessage()
                .withConnectionFactoryProviderFn(
                    probingFactoryFn(probeId, syncNoPrefetchUrl(), false, false))
                .withUsername(BASE_OPTIONS.getJmsUsername())
                .withPassword(BASE_OPTIONS.getJmsPassword())
                .withQueue(queue)
                .withAcknowledgeMode(JmsIO.AcknowledgeMode.CLIENT_ACKNOWLEDGE)
                .withReceiveTimeout(Duration.millis(100))
                .withCloseTimeout(Duration.standardSeconds(1))
                .withCoder(StringUtf8Coder.of())
                .withMessageMapper(msg -> ((TextMessage) msg).getText()))
        .apply("HoldAndFailMsg1", ParDo.of(new HoldAndFailMsg1Fn(probeId, false)));

    PipelineResult result = p.run();
    try {
      assertTrue(probe.msg1InProcess.await(30, TimeUnit.SECONDS));
      assertThrows(
          RuntimeException.class, () -> result.waitUntilFinish(Duration.standardSeconds(15)));
    } finally {
      cancelQuietly(result);
    }
    Thread.sleep(1500);
    List<String> remaining = browseQueue(queue);
    dumpDiagnostics("Control (prism_disable_sdf_split)", remaining);
    assertFalse(
        "Did not expect msg-1 to be ACKed when SDF split is disabled and bundle 1 fails",
        probe.msg1Acked.getCount() == 0);
    assertTrue("Expected msg-1 to remain in ActiveMQ", remaining.contains("msg-1"));
  }

  /**
   * Issue 2c (runner-independent check against real ActiveMQ): if checkpoint {@code #0} is taken
   * without being committed or finalized, and checkpoint {@code #1} on the same reader is later
   * finalized, {@code removeUpTo(1)} acknowledges {@code msg-uncommitted} on ActiveMQ as well.
   */
  @Test
  public void testIssue2c_uncommittedEarlierCheckpointAcknowledgedOnDirectReader()
      throws Exception {
    String queue = newQueue("issue2c-direct-uncommitted-earlier-cp");
    publishMessages(queue, "msg-uncommitted", "msg-committed");

    UnboundedSource<String, JmsCheckpointMark> source =
        JmsIO.<String>readMessage()
            .withConnectionFactoryProviderFn(
                probingFactoryFn(probeId, syncNoPrefetchUrl(), false, false))
            .withUsername(BASE_OPTIONS.getJmsUsername())
            .withPassword(BASE_OPTIONS.getJmsPassword())
            .withQueue(queue)
            .withAcknowledgeMode(JmsIO.AcknowledgeMode.CLIENT_ACKNOWLEDGE)
            .withReceiveTimeout(Duration.millis(500))
            .withCloseTimeout(Duration.standardSeconds(5))
            .withCoder(StringUtf8Coder.of())
            .withMessageMapper(msg -> ((TextMessage) msg).getText())
            .createSource();

    UnboundedSource.UnboundedReader<String> reader = source.createReader(BASE_OPTIONS, null);
    try {
      assertTrue(reader.start());
      JmsCheckpointMark uncommittedCp = (JmsCheckpointMark) reader.getCheckpointMark();
      probe.events.add("tookUncommittedCp:" + uncommittedCp);

      assertTrue(reader.advance());
      JmsCheckpointMark committedCp = (JmsCheckpointMark) reader.getCheckpointMark();
      probe.events.add("tookCommittedCp:" + committedCp);

      committedCp.finalizeCheckpoint();
    } finally {
      reader.close();
    }

    List<String> remaining = browseQueue(queue);
    dumpDiagnostics("Issue 2c (direct UnboundedReader on ActiveMQ)", remaining);
    assertFalse(
        "Expected msg-uncommitted to be removed from ActiveMQ via removeUpTo",
        remaining.contains("msg-uncommitted"));
  }

  /**
   * Issue 3 (race between {@code removeUpTo(sequence)} and {@code acknowledge()} vs {@code
   * closeTimeout}): on unmodified {@code JmsIO.readMessage()} + {@code PrismRunner} ({@code
   * prism_disable_sdf_split}, {@code closeTimeout=Duration.ZERO}), bundle 1 commits {@code msg-1}
   * and stalls inside {@code Message.acknowledge()} (after {@code removeUpTo()} has already cleared
   * {@code PendingCheckpoints}). Bundle 2 hits a transient {@code JMSException} in {@code
   * receive()}, so {@code UnboundedSourceAsSDFRestrictionTracker.tryClaim} calls {@code
   * reader.close()}. After 1s, {@code abandonPendingCheckpointsAndCloseConnection()} closes the
   * ActiveMQ connection on another thread while {@code acknowledge()} is still executing, skips the
   * abandonment {@code INFO} log ({@code pendingCheckpointCount() == 0}), and causes ActiveMQ's
   * {@code acknowledge()} to throw {@code jakarta.jms.IllegalStateException}.
   */
  @Test
  public void testIssue3_closeTimeoutClosesConnectionDuringInFlightAcknowledge() throws Exception {
    String queue = newQueue("issue3-close-timeout-ack-race");
    publishMessages(queue, "msg-1");

    Pipeline p = newStreamingPipeline(1, true);
    p.apply(
            "ReadJms",
            JmsIO.<String>readMessage()
                .withConnectionFactoryProviderFn(
                    probingFactoryFn(probeId, syncNoPrefetchUrl(), true, true))
                .withUsername(BASE_OPTIONS.getJmsUsername())
                .withPassword(BASE_OPTIONS.getJmsPassword())
                .withQueue(queue)
                .withAcknowledgeMode(JmsIO.AcknowledgeMode.CLIENT_ACKNOWLEDGE)
                .withReceiveTimeout(Duration.millis(100))
                .withCloseTimeout(Duration.ZERO)
                .withCoder(StringUtf8Coder.of())
                .withMessageMapper(msg -> ((TextMessage) msg).getText()))
        .apply("Record", ParDo.of(new RecordFn(probeId)));

    PipelineResult result = p.run();
    try {
      assertTrue("Expected msg-1 to be processed", probe.msg1InProcess.await(30, TimeUnit.SECONDS));
      boolean ackStarted = probe.ackEntered.await(15, TimeUnit.SECONDS);
      boolean closedDuringAck = probe.connectionClosedDuringAck.await(15, TimeUnit.SECONDS);
      boolean ackFinished = probe.ackExited.await(15, TimeUnit.SECONDS);

      List<String> remaining = browseQueue(queue);
      dumpDiagnostics("Issue 3 (closeTimeout vs in-flight acknowledge)", remaining);

      assertTrue("Expected acknowledge() to start on bundle 1", ackStarted);
      assertTrue(
          "Expected connection.close() to fire while acknowledge() was still in flight",
          closedDuringAck);
      assertTrue("Expected acknowledge() to complete after connection close", ackFinished);
      assertTrue(
          "Expected ActiveMQ acknowledge() to throw JMSException; got=" + probe.ackException.get(),
          probe.ackException.get() instanceof JMSException);
      assertTrue(
          "Expected JmsIO log capture to record reader close with 1 checkpoint not finalized; logs="
              + probe.logHandler.messages,
          probe.logHandler.messages.stream()
              .anyMatch(m -> m.contains("1 checkpoint(s) not finalized")));
      assertFalse(
          "Expected JmsIO to skip abandonment INFO log because removeUpTo() already emptied"
              + " pendingCheckpoints",
          probe.logHandler.messages.stream()
              .anyMatch(m -> m.contains("checkpoint(s) not finalized within closeTimeout")));
      assertTrue(
          "Expected msg-1 to remain unacknowledged (redeliverable) on ActiveMQ queue",
          remaining.contains("msg-1"));
    } finally {
      probe.connectionClosedDuringAck.countDown();
      cancelQuietly(result);
    }
  }

  private Pipeline newStreamingPipeline(int desiredSplits, boolean disableSdfSplit) {
    PipelineOptions opts = TestPipeline.testingPipelineOptions();
    opts.as(PortablePipelineOptions.class).setJobEndpoint(null);
    if (disableSdfSplit) {
      opts.as(ExperimentalOptions.class)
          .setExperiments(Arrays.asList("beam_fn_api", "prism_disable_sdf_split"));
    }
    StreamingOptions streaming = opts.as(StreamingOptions.class);
    streaming.setStreaming(true);
    streaming.setDesiredNumUnboundedSourceSplits(desiredSplits);
    opts.as(ApplicationNameOptions.class)
        .setAppName("JmsIOCheckpointPrismIT-" + probeId.substring(0, 8));
    return Pipeline.create(opts);
  }

  private String syncNoPrefetchUrl() {
    String base = BASE_OPTIONS.getJmsBrokerUrl();
    String sep = base.contains("?") ? "&" : "?";
    return base + sep + "jms.prefetchPolicy.all=0&jms.sendAcksAsync=false";
  }

  private String newQueue(String prefix) {
    String q = prefix + "-" + UUID.randomUUID();
    createdQueues.add(q);
    return q;
  }

  private void publishMessages(String queueName, String... payloads) throws JMSException {
    ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(syncNoPrefetchUrl());
    try (Connection conn =
            cf.createConnection(BASE_OPTIONS.getJmsUsername(), BASE_OPTIONS.getJmsPassword());
        Session session = conn.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
      Queue queue = session.createQueue(queueName);
      try (MessageProducer producer = session.createProducer(queue)) {
        for (String payload : payloads) {
          producer.send(session.createTextMessage(payload));
        }
      }
    }
  }

  private List<String> browseQueue(String queueName) throws JMSException {
    List<String> result = new ArrayList<>();
    ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(syncNoPrefetchUrl());
    try (Connection conn =
        cf.createConnection(BASE_OPTIONS.getJmsUsername(), BASE_OPTIONS.getJmsPassword())) {
      conn.start();
      try (Session session = conn.createSession(false, Session.CLIENT_ACKNOWLEDGE);
          QueueBrowser browser = session.createBrowser(session.createQueue(queueName))) {
        Enumeration<?> en = browser.getEnumeration();
        while (en.hasMoreElements()) {
          Object obj = en.nextElement();
          result.add(
              obj instanceof TextMessage ? ((TextMessage) obj).getText() : String.valueOf(obj));
        }
      }
    }
    return result;
  }

  private void drainQueue(String queueName) {
    ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(syncNoPrefetchUrl());
    try (Connection conn =
        cf.createConnection(BASE_OPTIONS.getJmsUsername(), BASE_OPTIONS.getJmsPassword())) {
      conn.start();
      try (Session session = conn.createSession(false, Session.AUTO_ACKNOWLEDGE);
          MessageConsumer consumer = session.createConsumer(session.createQueue(queueName))) {
        while (consumer.receive(100) != null) {
          // drain
        }
      }
    } catch (Exception ignored) {
      // best-effort cleanup
    }
  }

  private static void cancelQuietly(@Nullable PipelineResult result) {
    if (result == null) {
      return;
    }
    try {
      PipelineResult.State state = result.getState();
      if (state == null || !state.isTerminal()) {
        result.cancel();
      }
    } catch (Exception ignored) {
      // ignore cancel errors
    }
  }

  private static void ensureLogHandlerAttached(Probe probe) {
    Logger logger = Logger.getLogger(JMS_LOGGER_NAME);
    probe.pinnedLogger = logger;
    for (Handler existing : logger.getHandlers()) {
      if (existing == probe.logHandler) {
        logger.setLevel(Level.FINE);
        return;
      }
    }
    probe.logHandler.setLevel(Level.FINE);
    logger.addHandler(probe.logHandler);
    logger.setLevel(Level.FINE);
  }

  private static void detachLogHandler(Probe probe) {
    Logger logger = Logger.getLogger(JMS_LOGGER_NAME);
    logger.removeHandler(probe.logHandler);
    probe.pinnedLogger = null;
  }

  private void dumpDiagnostics(String label, List<String> remaining) {
    StringBuilder sb = new StringBuilder();
    sb.append("\n=== ").append(label).append(" ===\n");
    sb.append("Remaining in ActiveMQ queue: ").append(remaining).append('\n');
    sb.append("Connections created: ").append(probe.connectionsCreated.get()).append('\n');
    sb.append("Events (").append(probe.events.size()).append("):\n");
    probe.events.stream().limit(80).forEach(e -> sb.append("  ").append(e).append('\n'));
    if (!probe.ackStacks.isEmpty()) {
      sb.append("Ack stacks:\n");
      probe.ackStacks.forEach(s -> sb.append("  ").append(s).append('\n'));
    }
    if (probe.ackException.get() != null) {
      sb.append("Ack exception: ").append(probe.ackException.get()).append('\n');
    }
    sb.append("Captured JmsIO logs (").append(probe.logHandler.messages.size()).append("):\n");
    probe.logHandler.messages.stream()
        .limit(80)
        .forEach(m -> sb.append("  ").append(m).append('\n'));
    System.out.print(sb);
  }

  private static String threadName() {
    return Thread.currentThread().getName();
  }

  private static String compactStack() {
    return Arrays.stream(new Throwable().getStackTrace())
        .limit(12)
        .map(StackTraceElement::toString)
        .collect(Collectors.joining(" <- "));
  }

  private static SerializableFunction<Void, ConnectionFactory> probingFactoryFn(
      String probeId,
      String brokerUrl,
      boolean stallMsg1AckUntilClose,
      boolean failReceiveAfterAck) {
    return ignored -> {
      Probe p = PROBES.get(probeId);
      if (p != null) {
        // Re-attach after BeamFnLoggingClient.installLogging() calls LogManager.reset().
        ensureLogHandlerAttached(p);
      }
      ActiveMQConnectionFactory delegate = new ActiveMQConnectionFactory(brokerUrl);
      return wrapConnectionFactory(delegate, probeId, stallMsg1AckUntilClose, failReceiveAfterAck);
    };
  }

  private static ConnectionFactory wrapConnectionFactory(
      ConnectionFactory delegate,
      String probeId,
      boolean stallMsg1AckUntilClose,
      boolean failReceiveAfterAck) {
    return (ConnectionFactory)
        Proxy.newProxyInstance(
            ConnectionFactory.class.getClassLoader(),
            new Class<?>[] {ConnectionFactory.class},
            (proxy, method, args) -> {
              Object res = invoke(delegate, method, args);
              if (res instanceof Connection) {
                Probe p = PROBES.get(probeId);
                int connNum = p != null ? p.connectionsCreated.incrementAndGet() : -1;
                if (p != null) {
                  p.events.add("createConnection#" + connNum + "@" + threadName());
                }
                return wrapConnection(
                    (Connection) res,
                    probeId,
                    connNum,
                    stallMsg1AckUntilClose,
                    failReceiveAfterAck);
              }
              return res;
            });
  }

  private static Connection wrapConnection(
      Connection delegate,
      String probeId,
      int connNum,
      boolean stallMsg1AckUntilClose,
      boolean failReceiveAfterAck) {
    return (Connection)
        Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              Probe p = PROBES.get(probeId);
              if ("close".equals(method.getName()) && p != null) {
                boolean inFlight = p.ackInFlight.get();
                p.events.add(
                    "connection#"
                        + connNum
                        + ".close(ackInFlight="
                        + inFlight
                        + ")@"
                        + threadName());
                if (inFlight) {
                  Object res = invoke(delegate, method, args);
                  p.connectionClosedDuringAck.countDown();
                  return res;
                }
              }
              Object res = invoke(delegate, method, args);
              if (res instanceof Session) {
                int sessNum = p != null ? p.sessionsCreated.incrementAndGet() : -1;
                if (p != null) {
                  p.events.add(
                      "conn#" + connNum + ".createSession#" + sessNum + "@" + threadName());
                  if (p.msg1ConnNum.get() == connNum) {
                    p.msg1CheckpointTaken.countDown();
                  }
                }
                return wrapSession(
                    (Session) res,
                    probeId,
                    connNum,
                    sessNum,
                    stallMsg1AckUntilClose,
                    failReceiveAfterAck);
              }
              return res;
            });
  }

  private static Session wrapSession(
      Session delegate,
      String probeId,
      int connNum,
      int sessNum,
      boolean stallMsg1AckUntilClose,
      boolean failReceiveAfterAck) {
    return (Session)
        Proxy.newProxyInstance(
            Session.class.getClassLoader(),
            new Class<?>[] {Session.class},
            (proxy, method, args) -> {
              Probe p = PROBES.get(probeId);
              if ("close".equals(method.getName()) && p != null) {
                p.events.add("session#" + sessNum + ".close@" + threadName());
              }
              Object res = invoke(delegate, method, args);
              if (res instanceof MessageConsumer) {
                return wrapConsumer(
                    (MessageConsumer) res,
                    probeId,
                    connNum,
                    sessNum,
                    stallMsg1AckUntilClose,
                    failReceiveAfterAck);
              }
              return res;
            });
  }

  private static MessageConsumer wrapConsumer(
      MessageConsumer delegate,
      String probeId,
      int connNum,
      int sessNum,
      boolean stallMsg1AckUntilClose,
      boolean failReceiveAfterAck) {
    return (MessageConsumer)
        Proxy.newProxyInstance(
            MessageConsumer.class.getClassLoader(),
            new Class<?>[] {MessageConsumer.class},
            (proxy, method, args) -> {
              Probe p = PROBES.get(probeId);
              if (method.getName().startsWith("receive") && p != null && failReceiveAfterAck) {
                if (p.ackInFlight.get() && p.injectedReceiveFailure.compareAndSet(false, true)) {
                  p.events.add(
                      "session#"
                          + sessNum
                          + ".receive->THROW(transient error while ack in flight)@"
                          + threadName());
                  throw new JMSException("Simulated transient receive error while ack in flight");
                }
                if (p.msg1Delivered.get() && p.ackEntered.getCount() > 0) {
                  Thread.sleep(50);
                  return null;
                }
              }
              Object res = invoke(delegate, method, args);
              if (res instanceof TextMessage) {
                TextMessage tm = (TextMessage) res;
                String text = tm.getText();
                if (p != null) {
                  p.events.add(
                      "conn#"
                          + connNum
                          + "/session#"
                          + sessNum
                          + ".receive="
                          + text
                          + "@"
                          + threadName());
                  if ("msg-1".equals(text)) {
                    p.msg1ConnNum.set(connNum);
                    p.msg1Delivered.set(true);
                  }
                }
                return wrapTextMessage(tm, text, probeId, sessNum, stallMsg1AckUntilClose);
              }
              return res;
            });
  }

  private static TextMessage wrapTextMessage(
      TextMessage delegate,
      String text,
      String probeId,
      int sessNum,
      boolean stallMsg1AckUntilClose) {
    return (TextMessage)
        Proxy.newProxyInstance(
            TextMessage.class.getClassLoader(),
            new Class<?>[] {TextMessage.class},
            (proxy, method, args) -> {
              if ("acknowledge".equals(method.getName())) {
                Probe p = PROBES.get(probeId);
                if (p != null) {
                  p.ackStacks.add(text + ": " + compactStack());
                  p.events.add("session#" + sessNum + ".ack.enter(" + text + ")@" + threadName());
                  if ("msg-1".equals(text)) {
                    p.ackInFlight.set(true);
                    p.ackEntered.countDown();
                    if (stallMsg1AckUntilClose) {
                      p.connectionClosedDuringAck.await(10, TimeUnit.SECONDS);
                    }
                  }
                }
                try {
                  Object res = invoke(delegate, method, args);
                  if (p != null) {
                    p.events.add("session#" + sessNum + ".ack.ok(" + text + ")@" + threadName());
                    if ("msg-1".equals(text)) {
                      p.msg1Acked.countDown();
                    }
                  }
                  return res;
                } catch (Throwable t) {
                  if (p != null) {
                    p.events.add(
                        "session#" + sessNum + ".ack.err(" + text + "):" + t + "@" + threadName());
                    p.ackException.set(t);
                  }
                  throw t;
                } finally {
                  if (p != null && "msg-1".equals(text)) {
                    p.ackInFlight.set(false);
                    p.ackExited.countDown();
                  }
                }
              }
              return invoke(delegate, method, args);
            });
  }

  private static Object invoke(Object target, Method method, Object @Nullable [] args)
      throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getTargetException();
    }
  }

  private static final class HoldAndFailMsg1Fn extends DoFn<String, Void> {
    private final String probeId;
    private final boolean waitForAck;

    HoldAndFailMsg1Fn(String probeId, boolean waitForAck) {
      this.probeId = probeId;
      this.waitForAck = waitForAck;
    }

    @ProcessElement
    public void processElement(@Element String element) throws InterruptedException {
      Probe active = PROBES.get(probeId);
      if (active == null) {
        return;
      }
      active.events.add("processElement:" + element + "@" + threadName());
      if ("msg-1".equals(element)) {
        active.msg1InProcess.countDown();
        if (waitForAck) {
          active.msg1Acked.await(15, TimeUnit.SECONDS);
          active.msg1AboutToFail.countDown();
        } else {
          Thread.sleep(2000);
        }
        throw new RuntimeException("Simulated downstream failure before commit");
      }
    }
  }

  private static final class HoldMsg1AndBlockersFn extends DoFn<String, Void> {
    private final String probeId;

    HoldMsg1AndBlockersFn(String probeId) {
      this.probeId = probeId;
    }

    @ProcessElement
    public void processElement(@Element String element) throws InterruptedException {
      Probe active = PROBES.get(probeId);
      if (active == null) {
        return;
      }
      active.events.add("processElement:" + element + "@" + threadName());
      if ("msg-1".equals(element)) {
        active.msg1InProcess.countDown();
        active.msg1Acked.await(90, TimeUnit.SECONDS);
        active.msg1AboutToFail.countDown();
        throw new RuntimeException("Simulated downstream failure before commit");
      } else if (element.startsWith("blocker-")) {
        active.blockersInProcess.countDown();
        active.releaseBlockers.await(90, TimeUnit.SECONDS);
      }
    }
  }

  private static final class RecordFn extends DoFn<String, Void> {
    private final String probeId;

    RecordFn(String probeId) {
      this.probeId = probeId;
    }

    @ProcessElement
    public void processElement(@Element String element) {
      Probe active = PROBES.get(probeId);
      if (active == null) {
        return;
      }
      active.events.add("processElement:" + element + "@" + threadName());
      if ("msg-1".equals(element)) {
        active.msg1InProcess.countDown();
      } else if ("msg-2".equals(element)) {
        active.msg2InProcess.countDown();
      }
    }
  }

  private static final class ObservingCheckpointMark implements UnboundedSource.CheckpointMark {
    final JmsCheckpointMark delegate;
    final @Nullable String probeId;
    final boolean pauseBeforeFinalize;

    ObservingCheckpointMark(
        JmsCheckpointMark delegate, @Nullable String probeId, boolean pauseBeforeFinalize) {
      this.delegate = delegate;
      this.probeId = probeId;
      this.pauseBeforeFinalize = pauseBeforeFinalize;
    }

    @Override
    public void finalizeCheckpoint() {
      Probe p = probeId == null ? null : PROBES.get(probeId);
      if (p != null) {
        p.events.add(
            "mark.finalizeCheckpoint("
                + delegate
                + ", pause="
                + pauseBeforeFinalize
                + ")@"
                + threadName());
      }
      if (pauseBeforeFinalize && p != null) {
        p.firstFinalizePaused.countDown();
        try {
          p.releaseFirstFinalize.await(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      delegate.finalizeCheckpoint();
    }

    @Override
    public String toString() {
      return delegate.toString();
    }
  }

  private static final class ObservingCheckpointMarkCoder
      extends CustomCoder<ObservingCheckpointMark> {
    private final Coder<JmsCheckpointMark> delegate;

    ObservingCheckpointMarkCoder(Coder<JmsCheckpointMark> delegate) {
      this.delegate = delegate;
    }

    @Override
    public void encode(ObservingCheckpointMark value, OutputStream outStream) throws IOException {
      delegate.encode(value.delegate, outStream);
    }

    @Override
    public ObservingCheckpointMark decode(InputStream inStream) throws IOException {
      return new ObservingCheckpointMark(delegate.decode(inStream), null, false);
    }
  }

  private static class ObservingUnboundedSource
      extends UnboundedSource<String, ObservingCheckpointMark> {
    private final UnboundedSource<String, JmsCheckpointMark> delegate;
    private final String probeId;
    private final boolean delayFirstNonEmptyFinalize;

    ObservingUnboundedSource(
        UnboundedSource<String, JmsCheckpointMark> delegate,
        String probeId,
        boolean delayFirstNonEmptyFinalize) {
      this.delegate = delegate;
      this.probeId = probeId;
      this.delayFirstNonEmptyFinalize = delayFirstNonEmptyFinalize;
    }

    @Override
    public List<? extends UnboundedSource<String, ObservingCheckpointMark>> split(
        int desiredNumSplits, PipelineOptions options) throws Exception {
      List<ObservingUnboundedSource> out = new ArrayList<>();
      for (UnboundedSource<String, JmsCheckpointMark> s :
          delegate.split(desiredNumSplits, options)) {
        out.add(new ObservingUnboundedSource(s, probeId, delayFirstNonEmptyFinalize));
      }
      return out;
    }

    @Override
    public UnboundedReader<String> createReader(
        PipelineOptions options, @Nullable ObservingCheckpointMark checkpointMark)
        throws IOException {
      Probe p = PROBES.get(probeId);
      if (p != null) {
        p.events.add("source.createReader(cp=" + checkpointMark + ")@" + threadName());
      }
      JmsCheckpointMark inner = checkpointMark == null ? null : checkpointMark.delegate;
      UnboundedReader<String> reader = delegate.createReader(options, inner);
      return new UnboundedReader<String>() {
        @Override
        public boolean start() throws IOException {
          return reader.start();
        }

        @Override
        public boolean advance() throws IOException {
          return reader.advance();
        }

        @Override
        public String getCurrent() {
          return reader.getCurrent();
        }

        @Override
        public Instant getCurrentTimestamp() {
          return reader.getCurrentTimestamp();
        }

        @Override
        public void close() throws IOException {
          reader.close();
        }

        @Override
        public Instant getWatermark() {
          return reader.getWatermark();
        }

        @Override
        public CheckpointMark getCheckpointMark() {
          JmsCheckpointMark mark = (JmsCheckpointMark) reader.getCheckpointMark();
          int count = mark.getMessageCount();
          boolean pause = false;
          if (p != null) {
            p.events.add(
                "reader.getCheckpointMark=" + mark + "(count=" + count + ")@" + threadName());
            if (delayFirstNonEmptyFinalize
                && count > 0
                && p.armedFirstFinalizeDelay.compareAndSet(false, true)) {
              pause = true;
            }
          }
          return new ObservingCheckpointMark(mark, probeId, pause);
        }

        @Override
        public UnboundedSource<String, ?> getCurrentSource() {
          return ObservingUnboundedSource.this;
        }
      };
    }

    @Override
    public Coder<ObservingCheckpointMark> getCheckpointMarkCoder() {
      return new ObservingCheckpointMarkCoder(delegate.getCheckpointMarkCoder());
    }

    @Override
    public Coder<String> getOutputCoder() {
      return delegate.getOutputCoder();
    }
  }

  private static final class Probe {
    final AtomicInteger connectionsCreated = new AtomicInteger();
    final AtomicInteger sessionsCreated = new AtomicInteger();
    final AtomicInteger msg1ConnNum = new AtomicInteger(-1);
    final AtomicBoolean msg1Delivered = new AtomicBoolean();
    final AtomicBoolean ackInFlight = new AtomicBoolean();
    final AtomicBoolean injectedReceiveFailure = new AtomicBoolean();
    final AtomicBoolean armedFirstFinalizeDelay = new AtomicBoolean();
    final CountDownLatch msg1InProcess = new CountDownLatch(1);
    final CountDownLatch msg2InProcess = new CountDownLatch(1);
    final CountDownLatch msg1CheckpointTaken = new CountDownLatch(1);
    volatile CountDownLatch blockersInProcess = new CountDownLatch(0);
    final CountDownLatch releaseBlockers = new CountDownLatch(1);
    final CountDownLatch msg1Acked = new CountDownLatch(1);
    final CountDownLatch msg1AboutToFail = new CountDownLatch(1);
    final CountDownLatch ackEntered = new CountDownLatch(1);
    final CountDownLatch ackExited = new CountDownLatch(1);
    final CountDownLatch connectionClosedDuringAck = new CountDownLatch(1);
    final CountDownLatch firstFinalizePaused = new CountDownLatch(1);
    final CountDownLatch releaseFirstFinalize = new CountDownLatch(1);
    final AtomicReference<Throwable> ackException = new AtomicReference<>();
    final List<String> events = new CopyOnWriteArrayList<>();
    final List<String> ackStacks = new CopyOnWriteArrayList<>();
    final LogCaptureHandler logHandler = new LogCaptureHandler();

    @SuppressWarnings("UnusedVariable")
    volatile @Nullable Logger pinnedLogger;
  }

  private static final class LogCaptureHandler extends Handler {
    final List<String> messages = new CopyOnWriteArrayList<>();

    @Override
    public void publish(LogRecord record) {
      if (record.getMessage() != null) {
        messages.add(record.getLevel() + ": " + record.getMessage());
      }
    }

    @Override
    public void flush() {}

    @Override
    public void close() {}
  }
}
