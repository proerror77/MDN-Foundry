"""Disposable fixture bridge. The native Ballista wire schema and servers are v56."""

import base64
import hashlib
import json
import os
import re
import sys
import urllib.request
from pathlib import Path

import grpc
import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.parquet as parquet
from datafusion import SessionConfig, SessionContext
from google.protobuf.json_format import MessageToDict

import ballista_pb2 as proto
import ballista_pb2_grpc as rpc
from datafusion_pb2 import LogicalPlanNode

SCHEDULER = 'scheduler:50050'
EXECUTORS = set(os.environ.get('FOUNDRY_FIXTURE_EXECUTORS', 'executor-1,executor-2,executor-3').split(','))
METADATA = (('ballista-version', '56.0.0'),)
PLAN = 'SELECT id FROM orders WHERE "property.units" >= 3 ORDER BY id ASC'
SETTINGS = [
    proto.KeyValuePair(key=key, value=value) for key, value in {
        'ballista.execution.mode': 'staged',
        'ballista.planner.adaptive.enabled': 'false',
        'datafusion.execution.target_partitions': '8',
    }.items()
]
MAX_ROWS = 1_000
MAX_BYTES = 2 * 1024 * 1024


def emit(value):
    print(json.dumps(value, sort_keys=True), flush=True)


def trace(operation, response):
    print(json.dumps({
        'rpc': operation, 'response': MessageToDict(response, preserving_proto_field_name=True),
    }, sort_keys=True), file=sys.stderr, flush=True)


def submit(stub, attempt):
    if not re.fullmatch(r'[0-9a-f-]{36}', attempt):
        raise ValueError('invalid private attempt ID')
    directory = Path('/inputs') / attempt
    paths = sorted(directory.iterdir())
    if not 1 <= len(paths) <= 32 or sum(p.stat().st_size for p in paths) > MAX_BYTES:
        raise ValueError('input file bounds differ')
    if any(not p.is_file() or not re.fullmatch(r'p[0-9]{4}\.parquet', p.name) for p in paths):
        raise ValueError('unexpected input filename')
    session = stub.CreateUpdateSession(
        proto.CreateUpdateSessionParams(session_id=attempt, settings=SETTINGS), metadata=METADATA, timeout=4)
    if session.session_id != attempt:
        raise ValueError('session identity differs')
    # PyPI v55 supplies the fixture plan serializer. Check its bytes against the pinned v56 schema.
    context = SessionContext(SessionConfig().with_target_partitions(8))
    context.register_parquet('orders', str(directory) + '/')
    optimized = context.sql(PLAN).optimized_logical_plan()
    plan = LogicalPlanNode.FromString(optimized.to_bytes(context))
    wire = plan.SerializeToString(deterministic=True)
    plan.DiscardUnknownFields()
    if wire != plan.SerializeToString(deterministic=True):
        raise ValueError('fixture plan uses fields outside the v56 wire schema')
    response = stub.ExecuteQuery(
        proto.ExecuteQueryParams(session_id=attempt, operation_id=attempt, logical_plan=wire, settings=SETTINGS),
        metadata=METADATA, timeout=8)
    trace('ExecuteQuery', response)
    if (response.WhichOneof('result') != 'success' or response.operation_id != attempt
            or response.success.session_id != attempt):
        raise ValueError('native dispatch receipt differs')
    emit({'jobId': response.success.job_id, 'planSha256': hashlib.sha256(wire).hexdigest(),
          'optimizedPlan': optimized.display_indent(), 'serializerVersion': '55.0.0',
          'inputHashes': [hashlib.sha256(path.read_bytes()).hexdigest() for path in paths]})


def status(stub, job):
    try:
        response = stub.GetJobStatus(proto.GetJobStatusParams(job_id=job), metadata=METADATA, timeout=4)
    except grpc.RpcError as error:
        print(json.dumps({'rpc': 'GetJobStatus', 'jobId': job, 'code': error.code().name}), file=sys.stderr)
        return 'unknown', None, False
    trace('GetJobStatus', response)
    if not response.HasField('status') or response.status.job_id != job:
        return 'unknown', None, True
    state = response.status.WhichOneof('status') or 'unknown'
    if state == 'failed' and response.status.failed.error == 'Cancelled':
        state = 'cancelled'
    return state, response.status, True


def collect(stub, job):
    state, observation, _ = status(stub, job)
    if state != 'successful':
        raise ValueError('job does not have a successful native status')
    output = observation.successful
    if len(output.partition_location) != 1 or output.pipelined_output_locations:
        raise ValueError('global sort must return one staged partition')
    location = output.partition_location[0]
    endpoint, part, stats = location.executor_meta, location.partition_id, location.partition_stats
    if (part.job_id != job or part.partition_id != 0 or not location.HasField('partition_stats')
            or not 0 <= stats.num_rows <= MAX_ROWS or endpoint.host not in EXECUTORS or endpoint.port != 50051):
        raise ValueError('unexpected native result partition')
    request = proto.FetchPartition(job_id=job, stage_id=part.stage_id, partition_id=part.partition_id,
        host=endpoint.host, port=endpoint.port,
        layout=proto.SHUFFLE_LAYOUT_SORT if location.is_sort_shuffle else proto.SHUFFLE_LAYOUT_PASSTHROUGH)
    if location.HasField('file_id'):
        request.file_id = location.file_id
    ticket = flight.Ticket(proto.Action(fetch_partition=request).SerializeToString())
    with flight.connect(f'grpc://{endpoint.host}:{endpoint.port}') as client:
        reader = client.do_get(ticket, options=flight.FlightCallOptions(timeout=8))
        field = reader.schema.field(0)
        if reader.schema.names != ['id'] or not (
            pa.types.is_string(field.type) or pa.types.is_string_view(field.type)
        ):
            raise ValueError('unexpected native result schema')
        ids = []
        size = 0
        for chunk in reader:
            batch = chunk.data
            if batch is None:
                raise ValueError('native result chunk has no batch')
            size += batch.nbytes
            if size > MAX_BYTES or len(ids) + batch.num_rows > stats.num_rows:
                raise ValueError('native result exceeds its bounds')
            ids.extend(batch.column(0).to_pylist())
    if len(ids) != stats.num_rows or any(value is None for value in ids) or any(a >= b for a, b in zip(ids, ids[1:])):
        raise ValueError('native result count or global order differs')
    buffer = pa.BufferOutputStream()
    schema = pa.schema([pa.field('id', pa.string(), nullable=False)])
    parquet.write_table(pa.Table.from_arrays([pa.array(ids, type=pa.string())], schema=schema), buffer)
    data = bytes(buffer.getvalue())
    if len(data) > MAX_BYTES:
        raise ValueError('Parquet output exceeds its bounds')
    emit({'ordinal': 0, 'jobId': job, 'rows': len(ids), 'sha256': hashlib.sha256(data).hexdigest(),
          'parquet': base64.b64encode(data).decode()})


def ready():
    def get(path):
        with urllib.request.urlopen('http://' + SCHEDULER + path, timeout=2) as response:
            return json.load(response)
    version, executors = get('/api/version'), get('/api/executors')
    if version.get('version') != '56.0.0' or version.get('datafusion_version') != '56.0.0':
        raise ValueError(f'unexpected server version {version}')
    if {e['id'] for e in executors} != EXECUTORS or any(e['specification']['vcores'] != 1 for e in executors):
        raise ValueError('fixture executors are not ready')
    emit({'version': version, 'executors': executors})


def main():
    action, *args = sys.argv[1:]
    if action == 'version' and not args:
        with urllib.request.urlopen('http://' + SCHEDULER + '/api/version', timeout=2) as response:
            emit(json.load(response))
        return
    if action == 'ready' and not args:
        ready()
        return
    target, = args
    if not re.fullmatch(r'[a-zA-Z0-9-]{1,64}', target):
        raise ValueError('invalid fixture identity')
    with grpc.insecure_channel(SCHEDULER) as channel:
        stub = rpc.SchedulerGrpcStub(channel)
        if action == 'submit':
            submit(stub, target)
        elif action == 'status':
            state, observation, reachable = status(stub, target)
            emit({'status': state, 'present': observation is not None, 'reachable': reachable})
        elif action == 'cancel':
            response = stub.CancelJob(proto.CancelJobParams(job_id=target), metadata=METADATA, timeout=4)
            trace('CancelJob', response)
            emit({'acknowledged': response.cancelled})
        elif action == 'collect':
            collect(stub, target)
        else:
            raise ValueError('unknown fixture operation')


if __name__ == '__main__':
    main()
