import io
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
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
        mainfile_key: str | None = None,
    ):
        self.entry_id = entry_id
        self.mainfile = mainfile
        self.parser_name = parser_name
        self.process_status = process_status
        self.mainfile_key = mainfile_key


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
    def __init__(self, archive_logs: dict[str, list]):
        self._archive_logs = archive_logs

    def raw_isfile(self, _path: str):
        return True

    def read_archive(self, entry_id: str):
        logs = self._archive_logs.get(entry_id, [])

        class _Ctx:
            def __enter__(self):
                return {entry_id: {'processing_logs': logs}}

            def __exit__(self, _exc_type, _exc, _tb):
                return False

        return _Ctx()


class FakeUpload:
    """Fake upload with ``n_entries`` entries, each carrying one INFO and one WARNING
    processing log."""

    def __init__(
        self,
        upload_id: str,
        n_entries: int = 1,
        process_status: str = 'SUCCESS',
        failed_entries_count: int = 0,
    ):
        self.upload_id = upload_id
        self.published = False
        self.process_status = process_status
        self.total_entries_count = n_entries
        self.processed_entries_count = n_entries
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
        self.upload_files = _UploadFiles(archive_logs)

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


def _family_upload(upload_id: str = 'u1') -> FakeUpload:
    upload = FakeUpload(upload_id, n_entries=5)
    for index, entry in enumerate(upload._entries[1:3], start=1):
        entry.mainfile = upload._entries[0].mainfile
        entry.mainfile_key = f'child-{index}'
    return upload


def _patch_summary_config(monkeypatch, threshold: int, kibana_base_url: str = ''):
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


def _patch_entries(monkeypatch, uploads):
    def objects(upload_id, entry_id__in=None, mainfile__in=None):
        return [
            entry
            for entry in uploads[upload_id]._entries
            if (entry_id__in is None or entry.entry_id in entry_id__in)
            and (mainfile__in is None or entry.mainfile in mainfile__in)
        ]

    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Entry', SimpleNamespace(objects=objects))


@pytest.mark.parametrize(
    'published, entry_ids, other_mainfile',
    [
        (False, ['u1-e1'], False),
        (False, ['u1-e2', 'u1-e3', 'u1-e2', 'u1-e5'], True),
        (True, ['u1-e2'], False),
    ],
)
@pytest.mark.asyncio
async def test_selected_mainfiles_include_complete_entry_families(
    monkeypatch,
    published,
    entry_ids,
    other_mainfile,
):
    upload = _family_upload()
    upload.published = published
    if published:
        upload.staging_upload_files = None
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api({'u1': upload}))
    _patch_entries(monkeypatch, {'u1': upload})
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.datamodel.User.get', Mock(return_value=object())
    )
    monkeypatch.setattr(
        'nomad.app.v1.routers.uploads.utils.is_user_upload_writer', lambda *_: True
    )
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', AsyncMock())
    data = ReprocessSingleUploadInput(
        upload_id='u1', user_id='user', entry_ids=entry_ids
    )
    result = await reprocess_upload(data)
    expected_ids = ['u1-e1', 'u1-e2', 'u1-e3'] + (['u1-e5'] if other_mainfile else [])
    expected_mainfiles = (
        {'file_1.out', 'file_5.out'} if other_mainfile else {'file_1.out'}
    )
    assert set(result) == set(expected_ids)
    assert len(upload.process_calls) == 1
    assert set(upload.process_calls[0]['path_filter']) == expected_mainfiles
    assert len(upload.process_calls[0]['path_filter']) == len(expected_mainfiles)


@pytest.mark.parametrize(
    'problem',
    [
        'wrong-upload',
        'unauthorized',
        'unauthorized-whole-upload',
        'missing-file',
    ],
)
@pytest.mark.asyncio
async def test_invalid_target_never_starts_processing(monkeypatch, problem):
    upload = FakeUpload('u1', n_entries=2)
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api({'u1': upload}))
    _patch_entries(monkeypatch, {'u1': upload, 'other': FakeUpload('other')})
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.datamodel.User.get', Mock(return_value=object())
    )
    monkeypatch.setattr(
        'nomad.app.v1.routers.uploads.utils.is_user_upload_writer',
        lambda *_: not problem.startswith('unauthorized'),
    )
    entry_id = 'u1-e1'
    if problem == 'wrong-upload':
        entry_id = 'other-e1'
    elif problem == 'missing-file':
        monkeypatch.setattr(upload.upload_files, 'raw_isfile', lambda _: False)
    with pytest.raises(ApplicationError) as error:
        await reprocess_upload(
            ReprocessSingleUploadInput(
                upload_id='u1',
                user_id='user',
                entry_ids=None
                if problem == 'unauthorized-whole-upload'
                else [entry_id],
            )
        )
    assert error.value.non_retryable
    assert upload.process_calls == []


@pytest.mark.parametrize('entry_ids', [None, []])
@pytest.mark.asyncio
async def test_empty_entry_selection_reprocesses_whole_upload(monkeypatch, entry_ids):
    upload = FakeUpload('u1')
    get_upload = Mock(return_value=upload)
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', SimpleNamespace(get=get_upload))
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', AsyncMock())
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.datamodel.User.get', Mock(return_value=object())
    )
    monkeypatch.setattr(
        'nomad.app.v1.routers.uploads.utils.is_user_upload_writer', lambda *_: True
    )
    affected_ids = await reprocess_upload(
        ReprocessSingleUploadInput(upload_id='u1', user_id='user', entry_ids=entry_ids)
    )
    assert affected_ids is None
    assert upload.process_calls == [{}]


@pytest.mark.parametrize('user_id', ['   ', 'unknown'])
@pytest.mark.asyncio
async def test_invalid_initiator_cannot_start_processing(monkeypatch, user_id):
    upload = FakeUpload('u1')
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api({'u1': upload}))
    get_user = Mock(return_value=None)
    check_writer = Mock()
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.datamodel.User.get', get_user)
    monkeypatch.setattr(
        'nomad.app.v1.routers.uploads.utils.is_user_upload_writer', check_writer
    )
    with pytest.raises(ApplicationError) as error:
        await reprocess_upload(
            ReprocessSingleUploadInput(upload_id='u1', user_id=user_id)
        )
    assert error.value.non_retryable
    assert upload.process_calls == []
    check_writer.assert_not_called()
    if user_id.strip():
        get_user.assert_called_once_with(user_id=user_id)
    else:
        get_user.assert_not_called()


@pytest.mark.parametrize('threshold, expected_mode', [(4, 'full'), (3, 'kibana')])
@pytest.mark.asyncio
async def test_selected_summary_counts_only_affected_entries(
    monkeypatch, threshold, expected_mode
):
    upload = FakeUpload('u1', n_entries=10, failed_entries_count=7)
    upload._entries[2].process_status = 'FAILURE'
    upload._entries[3].process_status = 'READY'
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api({'u1': upload}))
    _patch_entries(monkeypatch, {'u1': upload})
    summary_upload = FakeUpload('summary', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(
        monkeypatch, threshold, kibana_base_url='http://localhost:5601'
    )
    selection = {'u1': ['u1-e2', 'u1-e3', 'u1-e4', 'missing']}
    expected_failures = 3  # Failed, incomplete, and missing entries.
    expected_archives = len(selection['u1']) - 1
    result = await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user',
            workflow_id='selected',
            upload_ids=['u1'],
            target_entry_ids=selection,
        )
    )
    assert result['failed_entries'] == expected_failures
    assert result['uploads'][0]['entry_status'] == '1 success, 3 failures'
    payload = json.loads(
        summary_upload.written_files['reprocessing_summary_selected.json']
    )
    assert payload['mode'] == expected_mode
    assert payload['total_entries'] == len(selection['u1'])
    assert payload['target_entry_ids'] == selection
    details = payload['uploads']['u1']
    assert details['stats']['total_entries'] == len(selection['u1'])
    assert details['stats']['failed'] == expected_failures
    assert details['stats']['total_warnings'] == expected_archives
    if expected_mode == 'full':
        assert {entry['entry_id'] for entry in details['entries']} == set(
            selection['u1']
        )
        assert (
            next(
                entry for entry in details['entries'] if entry['entry_id'] == 'missing'
            )['status']
            == 'MISSING'
        )
    else:
        query = details['kibana']['query']
        assert 'nomad.entry_id:' in query
        assert all(json.dumps(entry_id) in query for entry_id in selection['u1'])
        assert 'u1-e1"' not in query
    metadata = json.loads(
        summary_upload.written_files['reprocessing_summary_selected.archive.json']
    )['metadata']
    assert '4 entries, 3 failures' in metadata['comment']


@pytest.mark.asyncio
async def test_selected_mainfiles_track_added_and_removed_children(monkeypatch):
    upload = _family_upload()
    process = upload.process_upload

    def reprocess(**kwargs):
        process(**kwargs)
        upload._entries = [
            entry for entry in upload._entries if entry.entry_id != 'u1-e3'
        ]
        upload._entries.append(
            FakeEntry(
                'u1-e6',
                mainfile='file_1.out',
                parser_name='fake_parser',
                process_status='FAILURE',
                mainfile_key='new-child',
            )
        )

    monkeypatch.setattr(upload, 'process_upload', reprocess)
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api({'u1': upload}))
    _patch_entries(monkeypatch, {'u1': upload})
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.datamodel.User.get', Mock(return_value=object())
    )
    monkeypatch.setattr(
        'nomad.app.v1.routers.uploads.utils.is_user_upload_writer', lambda *_: True
    )
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', AsyncMock())
    affected_ids = await reprocess_upload(
        ReprocessSingleUploadInput(upload_id='u1', user_id='user', entry_ids=['u1-e2'])
    )
    assert upload.process_calls == [{'path_filter': ['file_1.out']}]
    assert set(affected_ids) == {'u1-e1', 'u1-e2', 'u1-e3', 'u1-e6'}


@pytest.mark.asyncio
async def test_mixed_summary_includes_whole_upload_and_selected_entries(monkeypatch):
    whole_count = 3
    whole = FakeUpload('whole', n_entries=whole_count, failed_entries_count=1)
    whole.published = True
    whole.staging_upload_files = None
    whole._entries[-1].process_status = 'FAILURE'
    selected = FakeUpload('selected', n_entries=10, failed_entries_count=8)
    uploads = {'whole': whole, 'selected': selected}
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(uploads))
    _patch_entries(monkeypatch, uploads)
    summary = FakeUpload('summaries', n_entries=0)
    _patch_summary_upload(monkeypatch, summary)
    _patch_summary_config(monkeypatch, threshold=3)
    selection = {'whole': [], 'selected': ['selected-e2']}
    result = await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user',
            workflow_id='mixed',
            upload_ids=list(uploads),
            target_entry_ids=selection,
        )
    )
    assert result['failed_entries'] == 1
    assert [upload['entry_status'] for upload in result['uploads']] == [
        '2 success, 1 failures',
        '1 success, 0 failures',
    ]
    payload = json.loads(summary.written_files['reprocessing_summary_mixed.json'])
    assert payload['mode'] == 'kibana'
    assert payload['target_entry_ids'] == {'whole': None, 'selected': ['selected-e2']}
    assert payload['total_entries'] == whole_count + 1
    whole_details = payload['uploads']['whole']
    selected_details = payload['uploads']['selected']
    assert whole_details['stats']['total_entries'] == whole_count
    assert whole_details['stats']['failed'] == 1
    assert selected_details['stats']['total_entries'] == 1
    assert selected_details['stats']['failed'] == 0
    assert whole_details['kibana']['query'] == 'nomad.upload_id:"whole"'
    assert selected_details['kibana']['query'] == (
        'nomad.upload_id:"selected" and nomad.entry_id:("selected-e2")'
    )


@pytest.mark.asyncio
async def test_summary_waits_for_shared_upload_indexing(monkeypatch):
    upload = FakeUpload('u1')
    summary = FakeUpload('summaries', n_entries=0)
    uploads = {'u1': upload, 'summaries': summary}
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(uploads))
    _patch_entries(monkeypatch, uploads)
    _patch_summary_upload(monkeypatch, summary)
    _patch_summary_config(monkeypatch, threshold=200)
    process = summary.process_upload

    def start(**kwargs):
        process(**kwargs)
        summary.process_status = 'RUNNING'

    async def finish_indexing(_seconds):
        summary.process_status = 'SUCCESS'

    monkeypatch.setattr(summary, 'process_upload', start)
    sleep = AsyncMock(side_effect=finish_indexing)
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', sleep)
    await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user',
            workflow_id='wf',
            upload_ids=['u1'],
        )
    )
    sleep.assert_awaited_once_with(5)
    assert summary.process_status == 'SUCCESS'


@pytest.mark.asyncio
async def test_workflow_passes_mixed_targets_and_affected_entries_to_summary(
    monkeypatch,
):
    module = 'nomad_reprocessing_plugin.actions.reprocess_uploads_action.workflows'
    summary = {'failed_entries': 0, 'uploads': [], 'summary_file': 'summary.json'}
    targets = {'u1': None, 'u2': ['entry'], 'empty': None}
    affected_targets = {
        'u1': None,
        'u2': ['entry', 'parent', 'sibling'],
        'empty': None,
    }
    execute = AsyncMock(side_effect=[*affected_targets.values(), summary])
    monkeypatch.setattr(f'{module}.workflow.execute_activity', execute)
    monkeypatch.setattr(
        f'{module}.workflow.info', lambda: SimpleNamespace(workflow_id='wf')
    )
    data = ReprocessUploadsWorkflowInput(
        user_id='user',
        target_entry_ids={'u1': None, 'u2': ['entry'], 'empty': []},
    )
    result = await ReprocessUploadsWorkflow().run(data)
    assert result == summary
    calls = execute.await_args_list
    assert [call.args for call in calls[:-1]] == [
        (
            reprocess_upload,
            ReprocessSingleUploadInput(
                upload_id=upload_id,
                user_id='user',
                entry_ids=entry_ids,
            ),
        )
        for upload_id, entry_ids in targets.items()
    ]
    assert calls[-1].args == (
        build_reprocess_summary,
        BuildReprocessSummaryInput(
            user_id='user',
            workflow_id='wf',
            upload_ids=list(targets),
            target_entry_ids=affected_targets,
        ),
    )


@pytest.mark.asyncio
async def test_zero_target_workflow_writes_artifact_and_searchable_entry(monkeypatch):
    get_upload = Mock()
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', SimpleNamespace(get=get_upload))
    summary_upload = FakeUpload('summaries', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=0)

    async def execute(activity, argument, **kwargs):
        return await activity(argument)

    module = 'nomad_reprocessing_plugin.actions.reprocess_uploads_action.workflows'
    monkeypatch.setattr(
        f'{module}.workflow.execute_activity', AsyncMock(side_effect=execute)
    )
    monkeypatch.setattr(
        f'{module}.workflow.info', lambda: SimpleNamespace(workflow_id='empty')
    )
    result = await ReprocessUploadsWorkflow().run(
        ReprocessUploadsWorkflowInput(user_id='user', target_entry_ids={})
    )
    assert result['summary_upload_id'] == 'summaries'
    assert result['summary_file'] == 'reprocessing_summary_empty.json'
    assert result['summary_entry_mainfile'] == 'reprocessing_summary_empty.archive.json'
    assert result['uploads'] == []
    payload = json.loads(summary_upload.written_files[result['summary_file']])
    assert result['failed_entries'] == 0
    assert payload == {
        'mode': 'full',
        'total_entries': 0,
        'uploads': {},
        'target_entry_ids': {},
    }
    metadata = json.loads(
        summary_upload.written_files[result['summary_entry_mainfile']]
    )['metadata']
    assert metadata['references'] == []
    assert '0 upload(s), 0 entries, 0 failures' in metadata['comment']
    assert summary_upload.process_calls == [
        {'path_filter': result['summary_entry_mainfile']}
    ]
    get_upload.assert_not_called()


@pytest.mark.asyncio
async def test_reprocess_upload_activity_polls_until_processed(monkeypatch):
    states = ['RUNNING', 'RUNNING', 'SUCCESS']
    state_index = {'value': 0}

    class FakeUploadAPI:
        @staticmethod
        def get(upload_id: str):
            index = min(state_index['value'], len(states) - 1)
            upload = FakeUpload(upload_id, process_status=states[index])
            state_index['value'] += 1
            return upload

    sleep_calls: list[int] = []

    async def fake_sleep(seconds: int):
        sleep_calls.append(seconds)

    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', FakeUploadAPI)
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.asyncio.sleep', fake_sleep)
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.datamodel.User.get', Mock(return_value=object())
    )
    monkeypatch.setattr(
        'nomad.app.v1.routers.uploads.utils.is_user_upload_writer', lambda *_: True
    )

    result = await reprocess_upload(
        ReprocessSingleUploadInput(upload_id='u1', user_id='user')
    )

    assert result is None
    assert sleep_calls == [5, 5]


@pytest.mark.asyncio
async def test_build_reprocess_summary_full_mode(monkeypatch):
    """Below the threshold the summary holds full per-entry metadata and logs."""
    uploads: dict[str, FakeUpload] = {}
    monkeypatch.setattr(f'{ACTIVITIES_MODULE}.Upload', _fake_upload_api(uploads))
    summary_upload = FakeUpload('reprocessing-upload', n_entries=0)
    _patch_summary_upload(monkeypatch, summary_upload)
    _patch_summary_config(monkeypatch, threshold=200)

    result = await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user-1', workflow_id='wf-123', upload_ids=['u1']
        )
    )

    assert result == {
        'summary_upload_id': 'reprocessing-upload',
        'summary_file': 'reprocessing_summary_wf-123.json',
        'summary_entry_mainfile': 'reprocessing_summary_wf-123.archive.json',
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
            'status': 'SUCCESS',
            'stats': {
                'total_entries': 1,
                'successful': 1,
                'failed': 0,
                'total_errors': 0,
                'total_warnings': 1,
                'total_info': 1,
                'total_debug': 0,
                'total_critical': 0,
            },
            'entries': [
                {
                    'entry_id': 'u1-e1',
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
                    'high_priority_logs': [
                        {
                            'level': 'WARNING',
                            'event': 'watch out',
                            'entry_id': 'u1-e1',
                            'index': 1,
                            'timestamp': 't1',
                        }
                    ],
                    'processing_errors': [],
                    'logs': [
                        {'level': 'INFO', 'event': 'start', 'timestamp': 't0'},
                        {'level': 'WARNING', 'event': 'watch out', 'timestamp': 't1'},
                    ],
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

    await build_reprocess_summary(
        BuildReprocessSummaryInput(
            user_id='user-1', workflow_id='wf', upload_ids=['u1']
        )
    )

    payload = json.loads(summary_upload.written_files['reprocessing_summary_wf.json'])
    entry = payload['uploads']['u1']['entries'][0]
    assert entry['logs'] == []
    assert entry['log_stats'] == {
        'ERROR': 0,
        'WARNING': 0,
        'INFO': 0,
        'DEBUG': 0,
        'CRITICAL': 0,
    }


@pytest.mark.parametrize(
    'target_mode, expected_counts',
    [
        ('uploads', (2, 2)),
        ('entries', (1, 1)),
    ],
)
@pytest.mark.asyncio
async def test_reprocess_uploads_workflow(monkeypatch, target_mode, expected_counts):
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
    _patch_entries(
        monkeypatch,
        {upload_id: FakeUpload(upload_id, n_entries=2) for upload_id in upload_states},
    )
    monkeypatch.setattr(
        f'{ACTIVITIES_MODULE}.datamodel.User.get', Mock(return_value=object())
    )
    monkeypatch.setattr(
        'nomad.app.v1.routers.uploads.utils.is_user_upload_writer', lambda *_: True
    )
    _patch_summary_upload(monkeypatch, FakeUpload('reprocessing-upload', n_entries=0))
    _patch_summary_config(monkeypatch, threshold=200)
    entry_selections = {'u1': ['u1-e2'], 'u2': ['u2-e1']}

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
                    **(
                        {'target_upload_ids': ['u1', 'u2']}
                        if target_mode == 'uploads'
                        else {'target_entry_ids': entry_selections}
                    ),
                ),
                id='test-workflow',
                task_queue=task_queue,
            )
            expected = {
                'summary_upload_id': 'reprocessing-upload',
                'summary_file': 'reprocessing_summary_test-workflow.json',
                'summary_entry_mainfile': (
                    'reprocessing_summary_test-workflow.archive.json'
                ),
                'uploads': [
                    {
                        'upload_id': 'u1',
                        'status': 'SUCCESS',
                        'entry_status': f'{expected_counts[0]} success, 0 failures',
                    },
                    {
                        'upload_id': 'u2',
                        'status': 'SUCCESS',
                        'entry_status': f'{expected_counts[1]} success, 0 failures',
                    },
                ],
            }
            if target_mode != 'uploads':
                expected['failed_entries'] = 0
            assert result == expected
