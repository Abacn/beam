#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# pytype: skip-file

import io
import json
import logging
import os
import tempfile
import unittest
import zipfile
from types import SimpleNamespace
from unittest import mock

from apache_beam.options import pipeline_options
from apache_beam.portability.api import beam_job_api_pb2
from apache_beam.portability.api import beam_runner_api_pb2
from apache_beam.runners.portability import flink_dataproc_job_server
from apache_beam.runners.portability import flink_runner
from apache_beam.runners.portability import portable_runner


class _InMemoryGCS:
  """Minimal in-memory FileSystems stub for unit testing gs:// paths."""
  def __init__(self):
    self.files: dict[str, bytes] = {}

  def exists(self, path: str) -> bool:
    return path in self.files

  def create(self, path: str, **kwargs):
    store = self.files

    class _Writer(io.BytesIO):
      def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is None:
          store[path] = self.getvalue()
        return super().__exit__(exc_type, exc_val, exc_tb)

    return _Writer()

  def open(self, path: str, **kwargs):
    if path not in self.files:
      raise FileNotFoundError(path)
    return io.BytesIO(self.files[path])

  _pipeline_options = None

  def set_options(self, options):
    self._pipeline_options = options

  def delete(self, paths):
    for p in paths:
      self.files.pop(p, None)

  def match(self, patterns):
    results = []
    for pattern in patterns:
      prefix = pattern.rstrip('*')
      metas = [
          SimpleNamespace(path=p) for p in sorted(self.files)
          if p.startswith(prefix)
      ]
      results.append(SimpleNamespace(metadata_list=metas))
    return results


def _make_dataproc_job(
    job_id='dp-job-1', state_name='RUNNING', details='', driver_uri=None):
  return SimpleNamespace(
      reference=SimpleNamespace(job_id=job_id),
      status=SimpleNamespace(
          state=SimpleNamespace(name=state_name), details=details),
      driver_output_resource_uri=driver_uri)


class FlinkDataprocJobServerTest(unittest.TestCase):
  def test_parse_dataproc_master_url_short_form(self):
    options = pipeline_options.PipelineOptions(
        ['--project=my-proj', '--region=us-central1'])
    self.assertEqual(
        flink_dataproc_job_server.parse_dataproc_master_url(
            'dataproc://my-cluster', options),
        ('my-proj', 'us-central1', 'my-cluster'))

  def test_parse_dataproc_master_url_full_form(self):
    options = pipeline_options.PipelineOptions([])
    self.assertEqual(
        flink_dataproc_job_server.parse_dataproc_master_url(
            'dataproc://projects/p1/regions/us-east1/clusters/c1/', options),
        ('p1', 'us-east1', 'c1'))

  def test_parse_dataproc_master_url_missing_project_or_region(self):
    with self.assertRaisesRegex(ValueError, 'Missing GCP project'):
      flink_dataproc_job_server.parse_dataproc_master_url(
          'dataproc://my-cluster',
          pipeline_options.PipelineOptions(['--region=us-central1']))
    with self.assertRaisesRegex(ValueError, 'Missing GCP region'):
      flink_dataproc_job_server.parse_dataproc_master_url(
          'dataproc://my-cluster',
          pipeline_options.PipelineOptions(['--project=my-proj']))

  def test_parse_dataproc_master_url_invalid(self):
    options = pipeline_options.PipelineOptions([])
    for bad in ('http://host:8081', 'dataproc://', 'dataproc://a/b'):
      with self.assertRaises(ValueError):
        flink_dataproc_job_server.parse_dataproc_master_url(bad, options)

  def test_flink_runner_selects_dataproc_job_server(self):
    options = pipeline_options.PipelineOptions([
        '--flink_master=dataproc://projects/p/regions/r/clusters/c',
        '--unknown_opt=val',
    ])
    runner = flink_runner.FlinkRunner()
    handle = runner.create_job_service(options)
    self.assertIsInstance(
        handle.job_service, flink_dataproc_job_server.FlinkDataprocJobServer)
    self.assertEqual(
        options.view_as(pipeline_options.FlinkRunnerOptions).flink_master,
        '[auto]')
    opts_proto = handle.get_pipeline_options()
    self.assertEqual(opts_proto['beam:option:unknown_opt:v1'], 'val')

  def test_staging_dir_falls_back_to_cluster_bucket(self):
    cluster_client = mock.MagicMock()
    cluster_client.get_cluster.return_value = SimpleNamespace(
        config=SimpleNamespace(
            temp_bucket='dp-temp-bucket', config_bucket='dp-cfg-bucket'))
    options = pipeline_options.PipelineOptions([])
    server = flink_dataproc_job_server.FlinkDataprocJobServer(
        'dataproc://projects/p/regions/r/clusters/c',
        options,
        job_client=mock.MagicMock(),
        cluster_client=cluster_client)
    self.assertEqual(
        server.staging_dir(), 'gs://dp-temp-bucket/beam-flink-dataproc')
    cluster_client.get_cluster.assert_called_once_with(
        project_id='p', region='r', cluster_name='c')

  def test_end_to_end_submit_poll_and_metrics_file(self):
    gcs = _InMemoryGCS()
    job_client = mock.MagicMock()

    with tempfile.NamedTemporaryFile(suffix='.jar', delete=False) as tf:
      tf.write(b'fake-job-server-jar-bytes')
      fake_jar_path = tf.name

    try:
      options = pipeline_options.PipelineOptions([
          '--project=test-proj',
          '--region=us-central1',
          '--staging_location=gs://test-bucket/staging',
          f'--flink_job_server_jar={fake_jar_path}',
      ])

      def submit_side_effect(project_id, region, job):
        self.assertEqual(project_id, 'test-proj')
        self.assertEqual(region, 'us-central1')
        self.assertEqual(job['placement']['cluster_name'], 'test-cluster')
        flink_job = job['flink_job']
        self.assertEqual(
            flink_job['main_class'],
            'org.apache.beam.runners.flink.FlinkPipelineRunner')
        self.assertEqual(len(flink_job['jar_file_uris']), 2)

        # Verify lightweight pipeline JAR uploaded to GCS has BEAM-PIPELINE
        # metadata.
        pipeline_jar_uri = flink_job['jar_file_uris'][0]
        self.assertIn(pipeline_jar_uri, gcs.files)
        with zipfile.ZipFile(io.BytesIO(gcs.files[pipeline_jar_uri])) as zf:
          names = set(zf.namelist())
          self.assertIn('BEAM-PIPELINE/pipeline-manifest.json', names)
          self.assertIn('BEAM-PIPELINE/pipeline/pipeline.json', names)
          self.assertIn('BEAM-PIPELINE/pipeline/pipeline-options.json', names)

        # Simulate FlinkPipelineRunner writing metrics JSON to GCS.
        args = flink_job['args']
        metrics_path = args[args.index('--metrics-output-path') + 1]
        metrics_payload = {
            'metrics': {
                'attempted': [{
                    'urn': 'metric_urn',
                    'type': 'beam:metrics:sum_int64:v1',
                    'payload': 'AA==',
                    'labels': {
                        'PTRANSFORM': 'ptransform_id'
                    },
                }]
            }
        }
        gcs.files[metrics_path] = json.dumps(metrics_payload).encode('utf-8')
        return _make_dataproc_job(job_id='dp-123', state_name='PENDING')

      job_client.submit_job.side_effect = submit_side_effect
      job_client.get_job.side_effect = [
          _make_dataproc_job(job_id='dp-123', state_name='RUNNING'),
          _make_dataproc_job(job_id='dp-123', state_name='DONE'),
      ]

      with mock.patch.object(
          flink_dataproc_job_server, 'FileSystems', gcs), mock.patch.object(
              flink_dataproc_job_server.time, 'sleep'):
        server = flink_dataproc_job_server.FlinkDataprocJobServer(
            'dataproc://test-cluster', options, job_client=job_client)
        handle = portable_runner.JobServiceHandle(
            server, options, retain_unknown_options=True)
        job_id, _, state_stream = handle.submit(beam_runner_api_pb2.Pipeline())

        self.assertEqual([s.state for s in state_stream],
                         [
                             beam_job_api_pb2.JobState.STOPPED,
                             beam_job_api_pb2.JobState.RUNNING,
                             beam_job_api_pb2.JobState.DONE,
                         ])

        metrics_resp = server.GetJobMetrics(
            beam_job_api_pb2.GetJobMetricsRequest(job_id=job_id))
        self.assertEqual(len(metrics_resp.metrics.attempted), 1)
        self.assertEqual(metrics_resp.metrics.attempted[0].urn, 'metric_urn')
    finally:
      if os.path.exists(fake_jar_path):
        os.unlink(fake_jar_path)

  def test_extract_metrics_fallback_from_driver_output(self):
    sample_log = (
        'INFO FlinkPipelineRunner: Final accumulator values:\n'
        'INFO FlinkPipelineRunner: __metricscontainers : {\n'
        '  "metrics": {\n'
        '    "attempted": [{\n'
        '      "urn": "beam:metric:user:sum_int64:v1",\n'
        '      "type": "beam:metrics:sum_int64:v1",\n'
        '      "payload": "AA=="\n'
        '    }]\n'
        '  }\n'
        '}\n'
        'INFO FlinkPipelineRunner: Job finished successfully.\n')
    extracted = (
        flink_dataproc_job_server._extract_metrics_json_from_driver_output(
            sample_log))
    self.assertIsNotNone(extracted)
    parsed = json.loads(extracted)
    self.assertEqual(
        parsed['metrics']['attempted'][0]['urn'],
        'beam:metric:user:sum_int64:v1')

  def test_failure_surfaces_driver_output_message(self):
    gcs = _InMemoryGCS()
    driver_uri = 'gs://test-bucket/meta/jobs/dp-err/driveroutput'
    gcs.files[f'{driver_uri}.000000000'] = b'Exception in thread main: boom'
    job_client = mock.MagicMock()
    job_client.submit_job.return_value = _make_dataproc_job(
        job_id='dp-err', state_name='PENDING')
    job_client.get_job.return_value = _make_dataproc_job(
        job_id='dp-err',
        state_name='ERROR',
        details='Job failed on cluster',
        driver_uri=driver_uri)

    options = pipeline_options.PipelineOptions([
        '--project=test-proj',
        '--region=us-central1',
        '--staging_location=gs://test-bucket/staging',
        '--flink_job_server_jar=gs://test-bucket/jars/job-server.jar',
    ])
    with mock.patch.object(
        flink_dataproc_job_server, 'FileSystems', gcs), mock.patch.object(
            flink_dataproc_job_server.time, 'sleep'):
      server = flink_dataproc_job_server.FlinkDataprocJobServer(
          'dataproc://test-cluster', options, job_client=job_client)
      handle = portable_runner.JobServiceHandle(
          server, options, retain_unknown_options=True)
      _, message_stream, _ = handle.submit(beam_runner_api_pb2.Pipeline())
      msgs = [
          m.message_response for m in message_stream
          if m.HasField('message_response')
      ]
      self.assertEqual(len(msgs), 1)
      self.assertIn('Job failed on cluster', msgs[0].message_text)
      self.assertIn('Exception in thread main: boom', msgs[0].message_text)


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
