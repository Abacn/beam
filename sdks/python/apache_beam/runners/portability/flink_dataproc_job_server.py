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

"""A job server submitting portable pipelines to Flink via Dataproc FlinkJob API."""

# pytype: skip-file

import copy
import hashlib
import json
import logging
import os
import re
import tempfile
import time
import urllib
import zipfile
from typing import Optional

from google.protobuf import json_format

from apache_beam.io.filesystem import CompressionTypes
from apache_beam.io.filesystems import FileSystems
from apache_beam.options import pipeline_options
from apache_beam.portability.api import beam_job_api_pb2
from apache_beam.runners.portability import abstract_job_service
from apache_beam.runners.portability import job_server

try:
  from google.cloud import dataproc_v1
except ImportError:
  dataproc_v1 = None  # type: ignore

_LOGGER = logging.getLogger(__name__)

DATAPROC_SCHEME = 'dataproc://'
_FULL_RESOURCE_RE = re.compile(
    r'^projects/(?P<project>[^/]+)/regions/(?P<region>[^/]+)/'
    r'clusters/(?P<cluster>[^/]+)$')
_FLINK_PIPELINE_RUNNER_MAIN_CLASS = (
    'org.apache.beam.runners.flink.FlinkPipelineRunner')
_METRICS_ACCUMULATOR_MARKER = '__metricscontainers :'


def parse_dataproc_master_url(
    master_url: str,
    options: pipeline_options.PipelineOptions) -> tuple[str, str, str]:
  """Parses a Dataproc master URL into (project, region, cluster_name).

  Supported formats:
    - ``dataproc://<cluster_name>`` (reads ``--project`` and ``--region`` from
      ``GoogleCloudOptions``)
    - ``dataproc://projects/<project>/regions/<region>/clusters/<cluster_name>``
  """
  if not master_url.startswith(DATAPROC_SCHEME):
    raise ValueError(
        f'Expected Dataproc master URL starting with "{DATAPROC_SCHEME}", '
        f'got "{master_url}".')

  remainder = master_url[len(DATAPROC_SCHEME):].strip().strip('/')
  if not remainder:
    raise ValueError(
        'Dataproc master URL must include a cluster name, e.g. '
        '"dataproc://<cluster>" or '
        '"dataproc://projects/<project>/regions/<region>/clusters/<cluster>".')

  match = _FULL_RESOURCE_RE.match(remainder)
  if match:
    return (
        match.group('project'),
        match.group('region'),
        match.group('cluster'),
    )

  if '/' in remainder:
    raise ValueError(
        f'Invalid Dataproc master URL "{master_url}". Expected '
        '"dataproc://<cluster>" or '
        '"dataproc://projects/<project>/regions/<region>/clusters/<cluster>".')

  gcp_options = options.view_as(pipeline_options.GoogleCloudOptions)
  project = gcp_options.project
  region = gcp_options.region
  if not project:
    raise ValueError(
        'Missing GCP project for Dataproc cluster "%s". Specify --project or '
        'use "dataproc://projects/<project>/regions/<region>/clusters/%s".' %
        (remainder, remainder))
  if not region:
    raise ValueError(
        'Missing GCP region for Dataproc cluster "%s". Specify --region or '
        'use "dataproc://projects/<project>/regions/<region>/clusters/%s".' %
        (remainder, remainder))
  return project, region, remainder


def _sha256_file(path: str, chunk_size: int = 8 * 1024 * 1024) -> str:
  digest = hashlib.sha256()
  with open(path, 'rb') as fin:
    while True:
      chunk = fin.read(chunk_size)
      if not chunk:
        break
      digest.update(chunk)
  return digest.hexdigest()


def _upload_file_to_gcs(
    local_path: str, gcs_uri: str, chunk_size: int = 8 * 1024 * 1024) -> None:
  _LOGGER.info('Uploading %s to %s', local_path, gcs_uri)
  with (
      open(local_path, 'rb') as fin,
      FileSystems.create(gcs_uri,
                         compression_type=CompressionTypes.UNCOMPRESSED) as
      fout,
  ):
    while True:
      chunk = fin.read(chunk_size)
      if not chunk:
        break
      fout.write(chunk)


def _read_gcs_text(gcs_uri: str) -> str:
  with FileSystems.open(gcs_uri,
                        compression_type=CompressionTypes.UNCOMPRESSED) as fin:
    return fin.read().decode('utf-8', errors='replace')


def _read_driver_output(driver_output_resource_uri: Optional[str]) -> str:
  """Reads Dataproc driver output chunks from GCS, returning concatenated text."""
  if not driver_output_resource_uri:
    return ''
  try:
    match_results = FileSystems.match([f'{driver_output_resource_uri}.*'])
    paths = sorted(
        meta.path for result in match_results for meta in result.metadata_list)
    if not paths:
      return ''
    parts = []
    for path in paths:
      parts.append(_read_gcs_text(path))
    return ''.join(parts)
  except Exception as e:
    _LOGGER.warning(
        'Failed to read Dataproc driver output from %s: %s',
        driver_output_resource_uri,
        e)
    return ''


def _extract_metrics_json_from_driver_output(
    driver_output: str) -> Optional[str]:
  """Extracts the JSON-encoded GetJobMetricsResponse logged by FlinkPipelineRunner."""
  idx = driver_output.rfind(_METRICS_ACCUMULATOR_MARKER)
  if idx < 0:
    return None
  brace_start = driver_output.find('{', idx + len(_METRICS_ACCUMULATOR_MARKER))
  if brace_start < 0:
    return None
  decoder = json.JSONDecoder()
  try:
    _, end_offset = decoder.raw_decode(driver_output, brace_start)
  except json.JSONDecodeError:
    return None
  return driver_output[brace_start:end_offset]


def _ensure_dataproc_available():
  if dataproc_v1 is None:
    raise ImportError(
        'Using FlinkRunner with Dataproc (dataproc://) requires the '
        'google-cloud-dataproc package. Install Apache Beam with the [gcp] '
        'extra: `pip install "apache-beam[gcp]"`.')


class FlinkDataprocJobServer(abstract_job_service.AbstractJobServiceServicer):
  """A Job server that submits portable Beam pipelines to a Dataproc Flink
  cluster using the Dataproc FlinkJob API (no SSH required).

  Packages the Beam pipeline definition, options, and staged artifacts into a
  lightweight pipeline JAR, stages it (and a cached Flink job-server JAR) to
  GCS, and submits a Dataproc ``FlinkJob`` targeting
  ``org.apache.beam.runners.flink.FlinkPipelineRunner``.
  """
  def __init__(
      self,
      master_url: str,
      options: pipeline_options.PipelineOptions,
      job_client=None,
      cluster_client=None):
    super().__init__()
    self._master_url = master_url
    self._options = options
    self._project, self._region, self._cluster_name = parse_dataproc_master_url(
        master_url, options)

    flink_options = options.view_as(pipeline_options.FlinkRunnerOptions)
    self._executable_jar = flink_options.flink_job_server_jar
    self._flink_version = flink_options.flink_version

    job_server_options = options.view_as(pipeline_options.JobServerOptions)
    self._artifact_port = job_server_options.artifact_port
    self._artifacts_dir = job_server_options.artifacts_dir

    gcp_options = options.view_as(pipeline_options.GoogleCloudOptions)
    self._staging_location = gcp_options.staging_location
    self._temp_location = gcp_options.temp_location

    self._user_agent = options.view_as(pipeline_options.SetupOptions).user_agent
    self._job_client = job_client
    self._cluster_client = cluster_client
    self._resolved_staging_dir: Optional[str] = None
    self._staged_job_server_jar_uri: Optional[str] = None
    if FileSystems._pipeline_options is None:
      FileSystems.set_options(options)

  def start(self):
    return self

  def stop(self):
    pass

  def _get_job_client(self):
    if self._job_client is None:
      _ensure_dataproc_available()
      self._job_client = dataproc_v1.JobControllerClient(
          client_options={
              'api_endpoint': f'{self._region}-dataproc.googleapis.com:443'
          })
    return self._job_client

  def _get_cluster_client(self):
    if self._cluster_client is None:
      _ensure_dataproc_available()
      self._cluster_client = dataproc_v1.ClusterControllerClient(
          client_options={
              'api_endpoint': f'{self._region}-dataproc.googleapis.com:443'
          })
    return self._cluster_client

  def staging_dir(self) -> str:
    if self._resolved_staging_dir is not None:
      return self._resolved_staging_dir

    for candidate in (self._artifacts_dir,
                      self._staging_location,
                      self._temp_location):
      if candidate and candidate.startswith('gs://'):
        self._resolved_staging_dir = candidate.rstrip('/')
        return self._resolved_staging_dir

    cluster = self._get_cluster_client().get_cluster(
        project_id=self._project,
        region=self._region,
        cluster_name=self._cluster_name)
    bucket = cluster.config.temp_bucket or cluster.config.config_bucket
    if not bucket:
      raise ValueError(
          'Could not determine a GCS staging directory. Specify '
          '--staging_location=gs://<bucket>/<prefix> or '
          '--temp_location=gs://<bucket>/<prefix>.')
    self._resolved_staging_dir = f'gs://{bucket}/beam-flink-dataproc'
    return self._resolved_staging_dir

  def executable_jar(self) -> str:
    if self._executable_jar:
      if self._executable_jar.startswith('gs://'):
        return self._executable_jar
      if not os.path.exists(self._executable_jar):
        parsed = urllib.parse.urlparse(self._executable_jar)
        if not parsed.scheme:
          raise ValueError(
              'Unable to parse jar URL "%s". If using a full URL, make sure '
              'the scheme is specified. If using a local file path, make sure '
              'the file exists; you may have to first build the job server '
              'using `./gradlew runners:flink:%s:job-server:shadowJar`.' %
              (self._executable_jar, self._flink_version))
      url = self._executable_jar
    else:
      url = job_server.JavaJarJobServer.path_to_beam_jar(
          ':runners:flink:%s:job-server:shadowJar' % self._flink_version)
    return job_server.JavaJarJobServer.local_jar(
        url, user_agent=self._user_agent)

  def staged_job_server_jar_uri(self) -> str:
    if self._staged_job_server_jar_uri is not None:
      return self._staged_job_server_jar_uri

    jar_path = self.executable_jar()
    if jar_path.startswith('gs://'):
      self._staged_job_server_jar_uri = jar_path
      return jar_path

    sha_prefix = _sha256_file(jar_path)[:12]
    stem, ext = os.path.splitext(os.path.basename(jar_path))
    gcs_uri = f'{self.staging_dir()}/jars/{stem}-{sha_prefix}{ext}'
    if not FileSystems.exists(gcs_uri):
      _upload_file_to_gcs(jar_path, gcs_uri)
    else:
      _LOGGER.info('Reusing cached Flink job server JAR at %s', gcs_uri)
    self._staged_job_server_jar_uri = gcs_uri
    return gcs_uri

  def create_beam_job(self, job_id, job_name, pipeline, options):
    return DataprocFlinkBeamJob(
        project=self._project,
        region=self._region,
        cluster_name=self._cluster_name,
        job_client=self._get_job_client(),
        staging_dir=self.staging_dir(),
        job_server_jar_gcs_uri=self.staged_job_server_jar_uri(),
        job_id=job_id,
        job_name=job_name,
        pipeline=pipeline,
        options=options,
        artifact_port=self._artifact_port)

  def GetJobMetrics(self, request, context=None):
    if request.job_id not in self._jobs:
      raise LookupError('Job {} does not exist'.format(request.job_id))
    metrics_text = self._jobs[request.job_id].get_metrics()
    response = beam_job_api_pb2.GetJobMetricsResponse()
    if metrics_text:
      json_format.Parse(metrics_text, response)
    return response


class DataprocFlinkBeamJob(abstract_job_service.UberJarBeamJob):
  """Runs a single portable Beam job on Dataproc Flink via Dataproc's FlinkJob
  API by packaging pipeline metadata & artifacts into a lightweight JAR and
  pairing it with a cached Flink job-server JAR in GCS."""

  _DATAPROC_STATE_MAP = {
      'PENDING': beam_job_api_pb2.JobState.STARTING,
      'SETUP_DONE': beam_job_api_pb2.JobState.STARTING,
      'RUNNING': beam_job_api_pb2.JobState.RUNNING,
      'CANCEL_PENDING': beam_job_api_pb2.JobState.CANCELLING,
      'CANCEL_STARTED': beam_job_api_pb2.JobState.CANCELLING,
      'CANCELLED': beam_job_api_pb2.JobState.CANCELLED,
      'DONE': beam_job_api_pb2.JobState.DONE,
      'ERROR': beam_job_api_pb2.JobState.FAILED,
      'ATTEMPT_FAILURE': beam_job_api_pb2.JobState.FAILED,
  }

  def __init__(
      self,
      project: str,
      region: str,
      cluster_name: str,
      job_client,
      staging_dir: str,
      job_server_jar_gcs_uri: str,
      job_id: str,
      job_name: str,
      pipeline,
      options,
      artifact_port: int = 0):
    super().__init__(
        executable_jar=None,
        job_id=job_id,
        job_name=job_name,
        pipeline=pipeline,
        options=options,
        artifact_port=artifact_port)
    self._project = project
    self._region = region
    self._cluster_name = cluster_name
    self._job_client = job_client
    self._staging_dir = staging_dir.rstrip('/')
    self._job_server_jar_gcs_uri = job_server_jar_gcs_uri
    self._pipeline_jar_gcs_uri = (
        f'{self._staging_dir}/jobs/{self._job_id}/beam-pipeline.jar')
    self._metrics_gcs_uri = (
        f'{self._staging_dir}/jobs/{self._job_id}/metrics.json')
    self._dataproc_job_id: Optional[str] = None
    self._last_dataproc_job = None
    self._pipeline_jar_uploaded = False

  def prepare(self):
    # Create a lightweight pipeline JAR containing only BEAM-PIPELINE metadata
    # and staged artifacts rather than duplicating the full job-server fat JAR.
    fd, self._jar = tempfile.mkstemp(prefix='beam-dataproc-flink-', suffix='.jar')
    os.close(fd)
    with zipfile.ZipFile(self._jar, 'w'):
      pass
    self._start_artifact_service(self._jar, self._artifact_port)

  def _stop_artifact_service(self):
    # Same packaging as UberJarBeamJob, but write into our lightweight JAR.
    self._artifact_staging_server.stop(1)

    pipeline = copy.copy(self._pipeline_proto)
    if any(env.dependencies
           for env in pipeline.components.environments.values()):
      for env_id, deps in self._artifact_staging_service.resolved_deps(
          self._job_id).items():
        env = self._pipeline_proto.components.environments[env_id]
        del env.dependencies[:]
        env.dependencies.extend(deps)

    z = self._artifact_manager.zipfile_handle()
    with z.open(self.PIPELINE_PATH, 'w') as fout:
      fout.write(
          json_format.MessageToJson(self._pipeline_proto).encode('utf-8'))
    with z.open(self.PIPELINE_OPTIONS_PATH, 'w') as fout:
      fout.write(
          json_format.MessageToJson(self._pipeline_options).encode('utf-8'))
    with z.open(self.PIPELINE_MANIFEST, 'w') as fout:
      fout.write(
          json.dumps({
              'defaultJobName': self.PIPELINE_NAME
          }).encode('utf-8'))
    self._artifact_manager.close()

  def run(self):
    self._stop_artifact_service()
    try:
      _upload_file_to_gcs(self._jar, self._pipeline_jar_gcs_uri)
      self._pipeline_jar_uploaded = True
    finally:
      if os.path.exists(self._jar):
        os.unlink(self._jar)

    job_payload = {
        'placement': {
            'cluster_name': self._cluster_name,
        },
        'flink_job': {
            'main_class': _FLINK_PIPELINE_RUNNER_MAIN_CLASS,
            'jar_file_uris': [
                self._pipeline_jar_gcs_uri,
                self._job_server_jar_gcs_uri,
            ],
            'args': [
                '--metrics-output-path',
                self._metrics_gcs_uri,
            ],
        },
    }
    submitted = self._job_client.submit_job(
        project_id=self._project, region=self._region, job=job_payload)
    self._last_dataproc_job = submitted
    self._dataproc_job_id = submitted.reference.job_id
    _LOGGER.info(
        'Submitted Dataproc Flink job %s to cluster %s (%s/%s)',
        self._dataproc_job_id,
        self._cluster_name,
        self._project,
        self._region)

  def cancel(self):
    if self._dataproc_job_id:
      self._job_client.cancel_job(
          project_id=self._project,
          region=self._region,
          job_id=self._dataproc_job_id)

  def _cleanup_pipeline_jar(self):
    if self._pipeline_jar_uploaded:
      self._pipeline_jar_uploaded = False
      try:
        FileSystems.delete([self._pipeline_jar_gcs_uri])
      except Exception:
        _LOGGER.debug(
            'Failed to delete staged pipeline JAR %s',
            self._pipeline_jar_gcs_uri,
            exc_info=True)

  @classmethod
  def _map_dataproc_state(cls, dataproc_state) -> int:
    state_name = getattr(dataproc_state, 'name', str(dataproc_state))
    return cls._DATAPROC_STATE_MAP.get(
        state_name, beam_job_api_pb2.JobState.UNSPECIFIED)

  def _get_state(self):
    job = self._job_client.get_job(
        project_id=self._project,
        region=self._region,
        job_id=self._dataproc_job_id)
    self._last_dataproc_job = job
    beam_state = self._map_dataproc_state(job.status.state)
    if self.is_terminal_state(beam_state):
      self._cleanup_pipeline_jar()
    return beam_state, self.set_state(beam_state)

  def get_state(self):
    state, timestamp = self._get_state()
    if timestamp is None:
      return super().get_state()
    return state, timestamp

  def get_state_stream(self):
    def _state_iter():
      sleep_secs = 2.0
      while True:
        yield self.get_state()
        sleep_secs = min(30.0, sleep_secs * 1.2)
        time.sleep(sleep_secs)

    for state, timestamp in self.with_state_history(_state_iter()):
      yield state, timestamp
      if self.is_terminal_state(state):
        break

  def get_message_stream(self):
    for state, timestamp in self.get_state_stream():
      if state == beam_job_api_pb2.JobState.FAILED:
        details = ''
        driver_uri = None
        if self._last_dataproc_job is not None:
          details = getattr(self._last_dataproc_job.status, 'details', '') or ''
          driver_uri = getattr(
              self._last_dataproc_job, 'driver_output_resource_uri', None)
        driver_output = _read_driver_output(driver_uri)
        error_parts = [p for p in (details, driver_output[-4096:]) if p]
        error_text = '\n'.join(error_parts) or (
            f'Dataproc Flink job {self._dataproc_job_id} failed.')
        yield beam_job_api_pb2.JobMessage(
            message_id='dataproc_error',
            time=str(int(time.time() * 1000)),
            importance=beam_job_api_pb2.JobMessage.MessageImportance.
            JOB_MESSAGE_ERROR,
            message_text=error_text)
        yield state, timestamp
        break
      else:
        yield state, timestamp

  def get_metrics(self) -> Optional[str]:
    if FileSystems.exists(self._metrics_gcs_uri):
      metrics_text = _read_gcs_text(self._metrics_gcs_uri)
      try:
        FileSystems.delete([self._metrics_gcs_uri])
      except Exception:
        _LOGGER.debug(
            'Failed to delete metrics file %s',
            self._metrics_gcs_uri,
            exc_info=True)
      return metrics_text

    # Fallback for older job-server JARs that do not support
    # --metrics-output-path: extract __metricscontainers from Dataproc driver
    # output.
    if self._last_dataproc_job is None and self._dataproc_job_id:
      self._last_dataproc_job = self._job_client.get_job(
          project_id=self._project,
          region=self._region,
          job_id=self._dataproc_job_id)
    driver_uri = (
        getattr(self._last_dataproc_job, 'driver_output_resource_uri', None)
        if self._last_dataproc_job is not None else None)
    driver_output = _read_driver_output(driver_uri)
    metrics_json = _extract_metrics_json_from_driver_output(driver_output)
    if metrics_json is not None:
      return metrics_json
    raise LookupError(
        f'Found no metrics for Dataproc Flink job {self._dataproc_job_id}')
