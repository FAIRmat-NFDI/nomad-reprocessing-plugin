import io
import json

import pytest
from structlog.testing import capture_logs
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from nomad_reprocessing_plugin.actions.reprocess_uploads_action.activities import (
    build_reprocess_summary,
    reprocess_upload,
)
from nomad_reprocessing_plugin.actions.reprocess_uploads_action.models import (
    BuildReprocessSummaryInput,
    ReprocessSingleUploadInput,
    ReprocessUploadsWorkflowInput,
)
from nomad_reprocessing_plugin.actions.reprocess_uploads_action.workflows import (
    ReprocessUploadsWorkflow,
)

ACTIVITIES_MODULE = (
    'nomad_reprocessing_plugin.actions.reprocess_uploads_action.activities'
)


class FakeEntry:
    def __init__(
        self,
        entry_id: str,
        mainfile: str = '',
        parser_name: str = '',
        process_status: str = 'UNKNOWN',
    ):
        self.entry_id = entry_id
        self.mainfile = mainfile
        self.parser_name = parser_name
        self.process_status = process_status


class _StagingFiles:
    def __init__(self, sink: dict[str, str]):
        self._sink = sink

    def raw_file(self, path: str, _mode: str):
        sink = self._sink

        class _Ctx:
            def __enter__(self):
                self._buf = io.StringIO()
                return self._buf

            def __exit__(self, exc_type, _exc, _tb):
                if exc_type is None:
                    sink[path] = self._buf.getvalue()
                return False

        return _Ctx()


class _UploadFiles:
    def __init__(self, archive_logs: dict[str, list], entry_name: str | None = None):
        self._archive_logs = archive_logs
        self._entry_name = entry_name

    def read_archive(self, entry_id: str):
        logs = self._archive_logs.get(entry_id, [])
        archive = {'processing_logs': logs}
        if self._entry_name is not None:
            archive['metadata'] = {'entry_name': self._entry_name}

        class _Ctx:
            def __enter__(self):
                return {entry_id: archive}

            def __exit__(self, _exc_type, _exc, _tb):
                return False

        return _Ctx()


class FakeUpload:
    """Fake upload with ``n_entries`` entries, each carrying one INFO and one WARNING
    processing log, and, if given, the title ``entry_name``."""

    def __init__(  # noqa: PLR0913, PLR0917
        self,
        upload_id: str,
        n_entries: int = 1,
        process_status: str = 'SUCCESS',
        failed_entries_count: int = 0,
        processed_entries_count: int | None = None,
        upload_name: str | None = None,
        entry_name: str | None = None,
    ):
        self.upload_id = upload_id
        self.upload_name = upload_name
        self.process_status = process_status
        self.total_entries_count = n_entries
        self.processed_entries_count = (
            n_entries if processed_entries_count is None else processed_entries_count
        )
        self.failed_entries_count = failed_entries_count
        self.written_files: dict[str, str] = {}
        self.staging_upload_files = _StagingFiles(self.written_files)
        self.process_calls: list[dict] = []

        self._entries = [
            FakeEntry(
                f'{upload_id}-e{i + 1}',
                mainfile=f'file_{i + 1}.out',
                parser_name='fake_parser',
                process_status='SUCCESS',
            )
            for i in range(n_entries)
        ]
        archive_logs = {
            entry.entry_id: [
                {'level': 'INFO', 'event': 'start', 'timestamp': 't0'},
                {'level': 'WARNING', 'event': 'watch out', 'timestamp': 't1'},
            ]
            for entry in self._entries
        }
        self.upload_files = _UploadFiles(archive_logs, entry_name)

    def entries_sublist(self, start: int, end: int):
        return self._entries[start:end]

    def process_upload(self, **kwargs):
        self.process_calls.append(kwargs)
        return object()


def _fake_upload_api(uploads: dict[str, FakeUpload]):
    class FakeUploadAPI:
        @staticmethod
        def get(upload_id: str) -> FakeUpload:
            return uploads.setdefault(upload_id, FakeUpload(upload_id))

    return FakeUploadAPI


def _patch_summary_config(
    monkeypatch, threshold: int | None, kibana_base_url: str = ''
):
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}._get_summary_config',
        lambda: (threshold, kibana_base_url),
    )


def _patch_summary_upload(monkeypatch, upload: 'FakeUpload'):
    """Route the summary to a dedicated upload, bypassing Mongo/file-store lookup."""
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}._get_or_create_summary_upload',
        lambda user_id: upload,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'final_status, counts, expected',
    [
        pytest.param('SUCCESS', (1, 1, 0), ('info', 1, 0), id='clean'),
        pytest.param('SUCCESS', (2, 1, 0), ('warning', 1, 1), id='entries-skipped'),
        pytest.param('SUCCESS', (3, 3, 1), ('info', 2, 0), id='entry-failures-only'),
        pytest.param('FAILURE', (2, 2, 0), ('warning', 2, 0), id='upload-failed'),
        pytest.param('SUCCESS', (0, 0, 0), ('info', 0, 0), id='empty-upload'),
    ],
)
async def test_reprocess_upload_activity_polls_until_processed(
    monkeypatch, final_status, counts, expected
):
    """Once the upload is done its final counts are logged, as a warning if the
    upload failed or left entries unprocessed."""
    total, processed, failed = counts
    expected_level, expected_successful, expected_unprocessed = expected
    states = ['RUNNING', 'RUNNING', final_status]
    state_index = {'value': 0}

    class FakeUploadAPI:
        @staticmethod
        def get(upload_id: str):
            index = min(state_index['value'], len(states) - 1)
            upload = FakeUpload(
                upload_id,
                n_entries=total,
                process_status=states[index],
                processed_entries_count=processed,
                failed_entries_count=failed,
            )
            state_index['value'] += 1
            return upload

    sleep_calls: list[int] = []

    async def fake_sleep(seconds: int):
        sleep_calls.append(seconds)

    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', FakeUploadAPI)
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', fake_sleep)

    with capture_logs() as logs:
        result = await reprocess_upload(ReprocessSingleUploadInput(upload_id='u1'))

    assert result is None
    assert sleep_calls == [5, 5]
    assert logs == [
        {
            'event': 'upload reprocessed',
            'upload_id': 'u1',
            'status': final_status,
            'total_entries': total,
            'successful_entries': expected_successful,
            'failed_entries': failed,
            'unprocessed_entries': expected_unprocessed,
            'log_level': expected_level,
        },
    ]


@pytest.mark.asyncio
async def test_build_reprocess_summary_full_mode(monkeypatch):
    """Below the threshold the summary holds one block per entry, without its logs,
    and the titles of the upload and its entries."""
    uploads = {'u1': FakeUpload('u1', upload_name='My upload', entry_name='He GW')}
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(uploads))
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=200)

    with capture_logs() as logs:
        result = await build_reprocess_summary(
            BuildReprocessSummaryInput(
                user_id='user-1', workflow_id='wf-123', upload_ids=['u1']
            )
        )

    assert logs == [
        {
            'event': 'reprocessing finished',
            'uploads': 1,
            'total_entries': 1,
            'successful_entries': 1,
            'failed_entries': 0,
            'unprocessed_entries': 0,
            'problem_uploads': [],
            'summary_upload_id': 'reprocessing-upload',
            'summary_entry_id': 'QDQvk3A7pSFKiH6sJgdPLGrxPORG',
            'log_level': 'info',
        }
    ]
    assert result == {
        'summary_upload_id': 'reprocessing-upload',
        'summary_file': 'reprocessing_summary_wf-123.json',
        'summary_entry_mainfile': 'reprocessing_summary_wf-123.archive.json',
        'problem_uploads': [],
        'uploads': [
            {
                'upload_id': 'u1',
                'status': 'SUCCESS',
                'entry_status': '1 success, 0 failures',
            }
        ],
    }
    # searchable summary entry: metadata records which uploads the run touched,
    # and the archive file is processed so the entry gets indexed.
    entry_meta = json.loads(
        summary_upload.written_files['reprocessing_summary_wf-123.archive.json']
    )['metadata']
    assert entry_meta['entry_name'] == 'Reprocessing wf-123'
    assert entry_meta['references'] == ['u1']
    assert 'reprocessing_summary_wf-123.json' in entry_meta['comment']
    assert summary_upload.process_calls == [
        {'path_filter': 'reprocessing_summary_wf-123.archive.json'}
    ]
    written = summary_upload.written_files['reprocessing_summary_wf-123.json']
    payload = json.loads(written)
    assert payload['mode'] == 'full'
    assert payload['total_entries'] == 1
    assert payload['uploads'] == {
        'u1': {
            'upload_name': 'My upload',
            'status': 'SUCCESS',
            'stats': {
                'total_entries': 1,
                'successful': 1,
                'failed': 0,
                'unprocessed': 0,
                'total_errors': 0,
                'total_warnings': 1,
                'total_info': 1,
                'total_debug': 0,
                'total_critical': 0,
            },
            'entries': [
                {
                    'entry_id': 'u1-e1',
                    'entry_name': 'He GW',
                    'mainfile': 'file_1.out',
                    'parser': 'fake_parser',
                    'status': 'SUCCESS',
                    'log_stats': {
                        'ERROR': 0,
                        'WARNING': 1,
                        'INFO': 1,
                        'DEBUG': 0,
                        'CRITICAL': 0,
                    },
                    'high_priority_logs': [],
                    'processing_errors': [],
                }
            ],
        }
    }


@pytest.mark.asyncio
async def test_build_reprocess_summary_kibana_mode(monkeypatch):
    """Above the threshold the summary drops per-entry logs and points to Kibana."""
    n_entries = 5
    uploads: dict[str, FakeUpload] = {'big': FakeUpload('big', n_entries=n_entries)}
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(uploads))
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(
        monkeypatch, threshold=3, kibana_base_url='http://localhost:5601/'
    )

    await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user-1', workflow_id='wf-xl', upload_ids=['big']
        )
    )

    written = summary_upload.written_files['reprocessing_summary_wf-xl.json']
    payload = json.loads(written)
    assert payload['mode'] == 'kibana'
    assert payload['total_entries'] == n_entries

    big = payload['uploads']['big']
    assert 'entries' not in big  # per-entry logs are deferred to Kibana
    assert big['stats'] == {
        'total_entries': n_entries,
        'successful': n_entries,
        'failed': 0,
        'unprocessed': 0,
        'total_errors': 0,
        'total_warnings': n_entries,
        'total_info': n_entries,
        'total_debug': 0,
        'total_critical': 0,
    }
    assert big['kibana']['index'] == 'nomad-logs-*'
    assert big['kibana']['query'] == 'nomad.upload_id:"big"'
    assert big['kibana']['workflow_id'] == 'wf-xl'
    assert big['kibana']['url'].startswith('http://localhost:5601/app/discover#/?_a=')


@pytest.mark.parametrize(
    'threshold, expected_mode',
    [
        pytest.param(200, 'full', id='below-threshold-full'),
        pytest.param(4, 'full', id='at-threshold-full'),
        pytest.param(3, 'kibana', id='above-threshold-kibana'),
        pytest.param(0, 'kibana', id='zero-threshold-kibana'),
        pytest.param(None, 'full', id='no-threshold-full'),
    ],
)
@pytest.mark.asyncio
async def test_build_reprocess_summary_mode_threshold(
    monkeypatch, threshold, expected_mode
):
    """Two uploads with two entries each (4 total) switch mode around the threshold."""
    uploads: dict[str, FakeUpload] = {
        'u1': FakeUpload('u1', n_entries=2),
        'u2': FakeUpload('u2', n_entries=2),
    }
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(uploads))
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=threshold)
    expected_total = sum(upload.total_entries_count for upload in uploads.values())

    await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user-1', workflow_id='wf', upload_ids=['u1', 'u2']
        )
    )

    payload = json.loads(summary_upload.written_files['reprocessing_summary_wf.json'])
    assert payload['mode'] == expected_mode
    assert payload['total_entries'] == expected_total
    has_entries = 'entries' in payload['uploads']['u1']
    assert has_entries is (expected_mode == 'full')

    # regardless of mode, a searchable entry referencing both uploads is written
    # and processed
    entry_meta = json.loads(
        summary_upload.written_files['reprocessing_summary_wf.archive.json']
    )['metadata']
    assert entry_meta['references'] == ['u1', 'u2']
    assert summary_upload.process_calls == [
        {'path_filter': 'reprocessing_summary_wf.archive.json'}
    ]


@pytest.mark.asyncio
async def test_build_reprocess_summary_missing_archive(monkeypatch):
    """An unreadable archive yields zeroed log stats rather than raising."""

    class BrokenUpload(FakeUpload):
        def __init__(self, upload_id: str):
            super().__init__(upload_id, n_entries=1)

            class _Broken:
                def read_archive(self, entry_id: str):
                    raise KeyError(entry_id)

            self.upload_files = _Broken()

    uploads = {'u1': BrokenUpload('u1')}
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(uploads))
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=200)

    with capture_logs() as logs:
        await build_reprocess_summary(
            BuildReprocessSummaryInput(
                user_id='user-1', workflow_id='wf', upload_ids=['u1']
            )
        )

    assert logs[0] == {
        'event': 'could not read archive',
        'entry_id': 'u1-e1',
        'log_level': 'warning',
    }

    payload = json.loads(summary_upload.written_files['reprocessing_summary_wf.json'])
    entry = payload['uploads']['u1']['entries'][0]
    assert 'logs' not in entry
    assert entry['high_priority_logs'] == []
    assert entry['log_stats'] == {
        'ERROR': 0,
        'WARNING': 0,
        'INFO': 0,
        'DEBUG': 0,
        'CRITICAL': 0,
    }


@pytest.mark.asyncio
async def test_reprocess_uploads_workflow(monkeypatch):
    upload_states = {
        'u1': ['RUNNING', 'SUCCESS'],
        'u2': ['RUNNING', 'RUNNING', 'SUCCESS'],
    }
    upload_indices = {'u1': 0, 'u2': 0}

    class FakeUploadAPI:
        @staticmethod
        def get(upload_id: str):
            if upload_id not in upload_states:
                return FakeUpload(upload_id, n_entries=2)
            states = upload_states[upload_id]
            index = min(upload_indices[upload_id], len(states) - 1)
            state = states[index]
            upload_indices[upload_id] += 1
            return FakeUpload(upload_id, n_entries=2, process_status=state)

    async def fake_sleep(_seconds: int):
        return None

    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', FakeUploadAPI)
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', fake_sleep)
    _patch_summary_upload(monkeypatch, FakeUpload('reprocessing-upload', n_entries=0))
    _patch_summary_config(monkeypatch, threshold=200)

    task_queue = 'test-reprocess-uploads-workflow'
    async with await WorkflowEnvironment.start_local() as env:
        async with Worker(
            env.client,
            task_queue=task_queue,
            workflows=[ReprocessUploadsWorkflow],
            activities=[reprocess_upload, build_reprocess_summary],
        ):
            result = await env.client.execute_workflow(
                ReprocessUploadsWorkflow.run,
                ReprocessUploadsWorkflowInput(
                    user_id='user-id',
                    target_upload_ids=['u1', 'u2'],
                ),
                id='test-workflow',
                task_queue=task_queue,
            )
            assert result == {
                'summary_upload_id': 'reprocessing-upload',
                'summary_file': 'reprocessing_summary_test-workflow.json',
                'summary_entry_mainfile': (
                    'reprocessing_summary_test-workflow.archive.json'
                ),
                'problem_uploads': [],
                'uploads': [
                    {
                        'upload_id': 'u1',
                        'status': 'SUCCESS',
                        'entry_status': '2 success, 0 failures',
                    },
                    {
                        'upload_id': 'u2',
                        'status': 'SUCCESS',
                        'entry_status': '2 success, 0 failures',
                    },
                ],
            }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'uploads, expected_unprocessed, expected_problem_uploads',
    [
        pytest.param(
            [FakeUpload('u1', n_entries=3)],
            {'u1': 0},
            [],
            id='clean',
        ),
        pytest.param(
            [FakeUpload('u1', n_entries=3, failed_entries_count=1)],
            {'u1': 0},
            [],
            id='entry-failures-only',
        ),
        pytest.param(
            [FakeUpload('u1', n_entries=3, process_status='FAILURE')],
            {'u1': 0},
            ['u1'],
            id='upload-failed',
        ),
        pytest.param(
            [FakeUpload('u1', n_entries=3, processed_entries_count=1)],
            {'u1': 2},
            ['u1'],
            id='entries-skipped',
        ),
        pytest.param(
            [
                FakeUpload(
                    'u1',
                    n_entries=98,
                    process_status='FAILURE',
                    processed_entries_count=1,
                )
            ],
            {'u1': 97},
            ['u1'],
            id='failed-and-skipped',
        ),
        pytest.param(
            [FakeUpload('u1', n_entries=0)],
            {'u1': 0},
            [],
            id='empty-upload',
        ),
        pytest.param(
            [
                FakeUpload('u1', n_entries=2),
                FakeUpload('u2', n_entries=2, process_status='FAILURE'),
            ],
            {'u1': 0, 'u2': 0},
            ['u2'],
            id='two-uploads-one-failed',
        ),
    ],
)
async def test_build_reprocess_summary_problem_uploads(
    monkeypatch, uploads, expected_unprocessed, expected_problem_uploads
):
    """Uploads that failed or have unprocessed entries are listed in the summary."""
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.Upload',
        _fake_upload_api({upload.upload_id: upload for upload in uploads}),
    )
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=200)

    result = await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user-1',
            workflow_id='wf',
            upload_ids=[upload.upload_id for upload in uploads],
        )
    )

    payload = json.loads(summary_upload.written_files['reprocessing_summary_wf.json'])
    assert result['problem_uploads'] == expected_problem_uploads
    assert payload['problem_uploads'] == expected_problem_uploads
    assert {
        upload_id: upload['stats']['unprocessed']
        for upload_id, upload in payload['uploads'].items()
    } == expected_unprocessed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'uploads, expected',
    [
        pytest.param(
            [FakeUpload('u1', n_entries=2, failed_entries_count=1)],
            ('info', 1, 2, (1, 1, 0), []),
            id='entry-failed',
        ),
        pytest.param(
            [FakeUpload('u1'), FakeUpload('u2', process_status='FAILURE')],
            ('error', 2, 2, (2, 0, 0), ['u2']),
            id='two-uploads-one-failed',
        ),
    ],
)
async def test_build_reprocess_summary_logs_run_totals(monkeypatch, uploads, expected):
    """The run ends with one line of totals, an error if it has problem uploads."""
    level, n_uploads, n_entries, (successful, failed, unprocessed), problems = expected
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.Upload',
        _fake_upload_api({upload.upload_id: upload for upload in uploads}),
    )
    _patch_summary_upload(monkeypatch, FakeUpload('reprocessing-upload', n_entries=0))
    _patch_summary_config(monkeypatch, threshold=200)

    with capture_logs() as logs:
        await build_reprocess_summary(
            BuildReprocessSummaryInput(
                user_id='user-1',
                workflow_id='wf-123',
                upload_ids=[upload.upload_id for upload in uploads],
            )
        )

    assert logs == [
        {
            'event': 'reprocessing finished',
            'uploads': n_uploads,
            'total_entries': n_entries,
            'successful_entries': successful,
            'failed_entries': failed,
            'unprocessed_entries': unprocessed,
            'problem_uploads': problems,
            'summary_upload_id': 'reprocessing-upload',
            'summary_entry_id': 'QDQvk3A7pSFKiH6sJgdPLGrxPORG',
            'log_level': level,
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'uploads, expected_problem_uploads',
    [
        pytest.param(
            {'u1': {'process_status': 'FAILURE'}},
            ['u1'],
            id='upload-failed',
        ),
        pytest.param(
            {'u1': {'processed_entries_count': 1}},
            ['u1'],
            id='entries-skipped',
        ),
        pytest.param(
            {'u1': {}, 'u2': {'process_status': 'FAILURE'}},
            ['u2'],
            id='two-uploads-one-failed',
        ),
    ],
)
async def test_reprocess_uploads_workflow_fails_on_problem_uploads(
    monkeypatch, uploads, expected_problem_uploads
):
    """The workflow fails after the summary of all uploads has been written."""
    fake_uploads = {
        upload_id: FakeUpload(upload_id, n_entries=2, **kwargs)
        for upload_id, kwargs in uploads.items()
    }

    async def fake_sleep(_seconds: int):
        return None

    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(fake_uploads))
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', fake_sleep)
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=200)

    task_queue = 'test-reprocess-uploads-workflow-failure'
    async with await WorkflowEnvironment.start_local() as env:
        async with Worker(
            env.client,
            task_queue=task_queue,
            workflows=[ReprocessUploadsWorkflow],
            activities=[reprocess_upload, build_reprocess_summary],
        ):
            with pytest.raises(WorkflowFailureError) as error:
                await env.client.execute_workflow(
                    ReprocessUploadsWorkflow.run,
                    ReprocessUploadsWorkflowInput(
                        user_id='user-id',
                        target_upload_ids=list(uploads),
                    ),
                    id='test-workflow',
                    task_queue=task_queue,
                )

    assert isinstance(error.value.cause, ApplicationError)
    for upload_id in expected_problem_uploads:
        assert upload_id in error.value.cause.message
    payload = json.loads(
        summary_upload.written_files['reprocessing_summary_test-workflow.json']
    )
    assert payload['problem_uploads'] == expected_problem_uploads
    assert list(payload['uploads']) == list(uploads)


@pytest.mark.asyncio
async def test_build_reprocess_summary_lists_no_debug_logs(monkeypatch):
    """Critical and error messages are listed by severity with their position in
    the entry's logs; warning, info and debug messages are only counted."""
    upload = FakeUpload('u1', n_entries=1)
    upload.upload_files = _UploadFiles(
        {
            'u1-e1': [
                {'level': 'DEBUG', 'event': 'detail', 'timestamp': 't0'},
                {'level': 'WARNING', 'event': 'watch out', 'timestamp': 't1'},
                {'level': 'INFO', 'event': 'step', 'timestamp': 't2'},
                {'level': 'ERROR', 'event': 'broken', 'timestamp': 't3'},
                {'level': 'CRITICAL', 'event': 'fatal', 'timestamp': 't4'},
            ]
        }
    )
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api({'u1': upload}))
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=200)

    await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user-1', workflow_id='wf', upload_ids=['u1']
        )
    )

    payload = json.loads(summary_upload.written_files['reprocessing_summary_wf.json'])
    entry = payload['uploads']['u1']['entries'][0]
    assert 'logs' not in entry
    assert entry['log_stats'] == {
        'ERROR': 1,
        'WARNING': 1,
        'INFO': 1,
        'DEBUG': 1,
        'CRITICAL': 1,
    }
    assert [(log['level'], log['index']) for log in entry['high_priority_logs']] == [
        ('CRITICAL', 4),
        ('ERROR', 3),
    ]
