import pytest
from nomad.datamodel import EntryArchive
from nomad.utils import get_logger

from nomad_reprocessing_plugin.actions.reprocess_uploads_action.activities import (
    SUMMARY_SECTION_DEF,
    _build_summary_entry_data,
)
from nomad_reprocessing_plugin.schema_packages.summary import (
    EntrySummary,
    ReprocessingSummary,
    UploadSummary,
)


def _stats(total: int, successful: int, failed: int, warnings: int = 0) -> dict:
    return {
        'total_entries': total,
        'successful': successful,
        'failed': failed,
        'unprocessed': total - successful - failed,
        'total_errors': failed,
        'total_warnings': warnings,
        'total_info': total,
        'total_debug': 0,
        'total_critical': 0,
    }


def _upload_data(
    upload_id: str, status: str, counts: tuple, upload_name: str = '', **extra
) -> dict:
    total, successful, failed, unprocessed, warnings = counts
    return {
        'upload_id': upload_id,
        'upload_name': upload_name,
        'status': status,
        'total_entries': total,
        'successful': successful,
        'failed': failed,
        'unprocessed': unprocessed,
        'n_critical': 0,
        'n_errors': failed,
        'n_warnings': warnings,
        'n_info': total,
        'n_debug': 0,
        **extra,
    }


FULL_ENTRY = {
    'entry_id': 'u1-e1',
    'entry_name': 'He GW',
    'mainfile': 'file_1.out',
    'parser': 'fake_parser',
    'status': 'FAILURE',
    'log_stats': {'ERROR': 1, 'WARNING': 2, 'INFO': 3, 'DEBUG': 4, 'CRITICAL': 0},
    'high_priority_logs': [
        {'level': 'ERROR', 'event': 'broken', 'entry_id': 'u1-e1', 'index': 0}
    ],
    'processing_errors': ['broken'],
}


@pytest.mark.parametrize(
    'detailed_summary, expected_problem_uploads, expected_uploads',
    [
        pytest.param(
            {
                'mode': 'full',
                'total_entries': 1,
                'problem_uploads': [],
                'uploads': {
                    'u1': {
                        'upload_name': 'My upload',
                        'status': 'SUCCESS',
                        'stats': _stats(1, 0, 1, warnings=2),
                        'entries': [FULL_ENTRY],
                    }
                },
            },
            [],
            [
                _upload_data(
                    'u1',
                    'SUCCESS',
                    (1, 0, 1, 0, 2),
                    upload_name='My upload',
                    entry_summaries=[
                        {
                            'entry_id': 'u1-e1',
                            'entry_name': 'He GW',
                            'mainfile': 'file_1.out',
                            'parser': 'fake_parser',
                            'status': 'FAILURE',
                            'n_critical': 0,
                            'n_errors': 1,
                            'n_warnings': 2,
                            'processing_errors': ['broken'],
                        }
                    ],
                )
            ],
            id='full-mode-lists-entries',
        ),
        pytest.param(
            {
                'mode': 'full',
                'total_entries': 0,
                'problem_uploads': [],
                'uploads': {
                    'u1': {
                        'upload_name': '',
                        'status': 'SUCCESS',
                        'stats': _stats(0, 0, 0),
                        'entries': [],
                    }
                },
            },
            [],
            [_upload_data('u1', 'SUCCESS', (0, 0, 0, 0, 0), entry_summaries=[])],
            id='empty-upload',
        ),
        pytest.param(
            {
                'mode': 'kibana',
                'total_entries': 500,
                'problem_uploads': ['u1'],
                'uploads': {
                    'u1': {
                        'upload_name': '',
                        'status': 'FAILURE',
                        'stats': _stats(500, 1, 0),
                        'kibana': {
                            'index': 'nomad-logs-*',
                            'query': 'nomad.upload_id:"u1"',
                            'workflow_id': 'wf',
                            'url': 'http://kibana/app/discover',
                        },
                    }
                },
            },
            ['u1'],
            [
                _upload_data(
                    'u1',
                    'FAILURE',
                    (500, 1, 0, 499, 0),
                    kibana_query='nomad.upload_id:"u1"',
                    kibana_url='http://kibana/app/discover',
                )
            ],
            id='kibana-mode-with-url',
        ),
        pytest.param(
            {
                'mode': 'kibana',
                'total_entries': 500,
                'problem_uploads': [],
                'uploads': {
                    'u1': {
                        'upload_name': '',
                        'status': 'SUCCESS',
                        'stats': _stats(500, 500, 0),
                        'kibana': {
                            'index': 'nomad-logs-*',
                            'query': 'nomad.upload_id:"u1"',
                            'workflow_id': 'wf',
                        },
                    }
                },
            },
            [],
            [
                _upload_data(
                    'u1',
                    'SUCCESS',
                    (500, 500, 0, 0, 0),
                    kibana_query='nomad.upload_id:"u1"',
                )
            ],
            id='kibana-mode-without-url',
        ),
        pytest.param(
            {'mode': 'full', 'total_entries': 0, 'problem_uploads': [], 'uploads': {}},
            [],
            [],
            id='no-uploads',
        ),
    ],
)
def test_build_summary_entry_data(
    detailed_summary, expected_problem_uploads, expected_uploads
):
    """The entry data repeats the statistics of the report, without log messages."""
    data = _build_summary_entry_data(detailed_summary, 'wf', 'summary.json')

    assert data == {
        'm_def': SUMMARY_SECTION_DEF,
        'workflow_id': 'wf',
        'mode': detailed_summary['mode'],
        'total_entries': detailed_summary['total_entries'],
        'report_file': 'summary.json',
        'problem_uploads': expected_problem_uploads,
        'upload_summaries': expected_uploads,
    }


def test_summary_entry_data_loads_with_schema():
    """The entry data deserialises into the `ReprocessingSummary` section."""
    data = _build_summary_entry_data(
        {
            'mode': 'full',
            'total_entries': 1,
            'problem_uploads': ['u1'],
            'uploads': {
                'u1': {
                    'upload_name': '',
                    'status': 'FAILURE',
                    'stats': _stats(1, 0, 1, warnings=2),
                    'entries': [FULL_ENTRY],
                }
            },
        },
        'wf',
        'summary.json',
    )

    archive = EntryArchive.m_from_dict({'data': data})

    assert isinstance(archive.data, ReprocessingSummary)
    assert UploadSummary.m_def.more['label_quantity'] == 'label'
    assert EntrySummary.m_def.more['label_quantity'] == 'label'
    assert archive.data.problem_uploads == ['u1']
    upload = archive.data.upload_summaries[0]
    assert (upload.upload_id, upload.status, upload.failed) == ('u1', 'FAILURE', 1)
    entry = upload.entry_summaries[0]
    assert (entry.mainfile, entry.status, entry.n_warnings) == (
        'file_1.out',
        'FAILURE',
        2,
    )
    assert entry.processing_errors == ['broken']


@pytest.mark.parametrize(
    'section, expected_label',
    [
        pytest.param(
            UploadSummary(upload_id='u1', upload_name='My upload'),
            'My upload',
            id='upload-with-title',
        ),
        pytest.param(
            UploadSummary(upload_id='u1', upload_name=''), 'u1', id='upload-no-title'
        ),
        pytest.param(
            EntrySummary(entry_id='e1', entry_name='He GW'),
            'He GW',
            id='entry-with-title',
        ),
        pytest.param(
            EntrySummary(entry_id='e1', entry_name=''), 'e1', id='entry-no-title'
        ),
    ],
)
def test_summary_label_is_title_else_id(section, expected_label):
    """Normalizing labels a section by its title, or by its id when it has none."""
    section.normalize(EntryArchive(), get_logger(__name__))

    assert section.label == expected_label
