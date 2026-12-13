import asyncio
import json
from urllib.parse import quote

from nomad import datamodel
from nomad.archive.storage import ArchiveError
from nomad.config import config
from nomad.files import StagingUploadFiles
from nomad.processing.base import ProcessStatus
from nomad.processing.data import Entry, Upload
from nomad.utils import generate_entry_id
from nomad.utils.structlogging import get_logger
from temporalio import activity

from nomad_reprocessing_plugin.actions.reprocess_uploads_action.models import (
    BuildReprocessSummaryInput,
    ReprocessSingleUploadInput,
)

logger = get_logger(__name__)

# Entry point id, see pyproject.toml [project.entry-points.'nomad.plugin']. Used to
# read deployment-level summary configuration (threshold, Kibana URL) at runtime.
ACTION_ENTRY_POINT_ID = (
    'nomad_reprocessing_plugin.actions:reprocess_uploads_action_entry_point'
)

# Elasticsearch/Kibana index pattern that NOMAD's Logstash log shipping writes to.
KIBANA_LOG_INDEX = 'nomad-logs-*'

# Section definition of the summary entry, see schema_packages/summary.py.
SUMMARY_SECTION_DEF = (
    'nomad_reprocessing_plugin.schema_packages.summary.ReprocessingSummary'
)

# Name of the dedicated upload that collects reprocessing summaries. One such upload
# per initiating user holds every run's summary artifact.
SUMMARY_UPLOAD_NAME = 'Reprocessing summaries'

LOG_LEVELS = ('ERROR', 'WARNING', 'INFO', 'DEBUG', 'CRITICAL')


@activity.defn
async def reprocess_upload(data: ReprocessSingleUploadInput) -> None:
    """Reprocess a single upload and poll until it is fully processed."""
    upload = Upload.get(data.upload_id)
    upload.process_upload()
    while True:
        await asyncio.sleep(5)
        upload = Upload.get(data.upload_id)
        if upload.process_status in ProcessStatus.STATUSES_COMPLETED:
            unprocessed = upload.total_entries_count - upload.processed_entries_count
            log = (
                logger.warning
                if upload.process_status != ProcessStatus.SUCCESS or unprocessed
                else logger.info
            )
            log(
                'upload reprocessed',
                upload_id=data.upload_id,
                status=upload.process_status,
                total_entries=upload.total_entries_count,
                successful_entries=(
                    upload.processed_entries_count - upload.failed_entries_count
                ),
                failed_entries=upload.failed_entries_count,
                unprocessed_entries=unprocessed,
            )
            return


@activity.defn
async def build_reprocess_summary(data: BuildReprocessSummaryInput) -> dict:
    """Build summary payload after all uploads have been reprocessed.

    Creates both a detailed summary (saved to file) and a compact summary (returned).
    Up to ``summary_entry_threshold`` total entries the detailed summary holds one
    block per entry with its status, log counts, processing errors and the critical
    and error messages. Above it the summary keeps only aggregate statistics
    plus a Kibana pointer. Without a threshold (``None``) the per-entry blocks are
    always written. The full logs are not copied; they are read on the entries.
    """
    threshold, kibana_base_url = _get_summary_config()

    uploads = [Upload.get(upload_id) for upload_id in data.upload_ids]
    total_entries = sum(upload.total_entries_count for upload in uploads)
    defer_to_kibana = threshold is not None and total_entries > threshold

    detailed_summary: dict = {
        'mode': 'kibana' if defer_to_kibana else 'full',
        'total_entries': total_entries,
        'problem_uploads': [],
        'uploads': {},
    }
    compact_results: list[dict] = []

    for upload in uploads:
        successful_entries = (
            upload.processed_entries_count - upload.failed_entries_count
        )
        failed_entries = upload.failed_entries_count
        if (
            upload.process_status != ProcessStatus.SUCCESS
            or upload.processed_entries_count < upload.total_entries_count
        ):
            detailed_summary['problem_uploads'].append(upload.upload_id)
        compact_results.append(
            {
                'upload_id': upload.upload_id,
                'status': upload.process_status,
                'entry_status': f'{successful_entries} success, {failed_entries} failures',
            }
        )

        if defer_to_kibana:
            detailed_summary['uploads'][upload.upload_id] = (
                _build_kibana_upload_summary(
                    upload,
                    successful_entries,
                    failed_entries,
                    data.workflow_id,
                    kibana_base_url,
                )
            )
        else:
            detailed_summary['uploads'][upload.upload_id] = _build_full_upload_summary(
                upload, successful_entries, failed_entries
            )

    summary_upload = _get_or_create_summary_upload(data.user_id)
    summary_filename = f'reprocessing_summary_{data.workflow_id}.json'
    with summary_upload.staging_upload_files.raw_file(
        summary_filename, 'wt'
    ) as summary_file:
        json.dump(detailed_summary, summary_file, indent=2)

    # Also record the run as a searchable entry: an archive file whose standard
    # EntryMetadata makes the run queryable by which uploads it touched and whose
    # `data` shows the results on the entry page. `references` holds the reprocessed
    # upload ids; `comment` carries compact stats and points back to the detailed
    # artifact.
    total_failures = sum(upload.failed_entries_count for upload in uploads)
    entry_filename = f'reprocessing_summary_{data.workflow_id}.archive.json'
    entry_archive = {
        'metadata': {
            'entry_name': f'Reprocessing {data.workflow_id}',
            'references': list(data.upload_ids),
            'comment': (
                f'{len(uploads)} upload(s), {total_entries} entries, '
                f'{total_failures} failures, '
                f'{len(detailed_summary["problem_uploads"])} problem upload(s); '
                f'mode={detailed_summary["mode"]}; '
                f'details: {summary_filename}'
            ),
        },
        'data': _build_summary_entry_data(
            detailed_summary, data.workflow_id, summary_filename
        ),
    }
    with summary_upload.staging_upload_files.raw_file(
        entry_filename, 'wt'
    ) as entry_file:
        json.dump(entry_archive, entry_file, indent=2)
    summary_upload.process_upload(path_filter=entry_filename)

    totals = {
        key: sum(
            upload['stats'][key] for upload in detailed_summary['uploads'].values()
        )
        for key in ('successful', 'failed', 'unprocessed')
    }
    log = logger.error if detailed_summary['problem_uploads'] else logger.info
    log(
        'reprocessing finished',
        uploads=len(detailed_summary['uploads']),
        total_entries=total_entries,
        successful_entries=totals['successful'],
        failed_entries=totals['failed'],
        unprocessed_entries=totals['unprocessed'],
        problem_uploads=detailed_summary['problem_uploads'],
        summary_upload_id=summary_upload.upload_id,
        summary_entry_id=generate_entry_id(summary_upload.upload_id, entry_filename),
    )
    return {
        'summary_upload_id': summary_upload.upload_id,
        'summary_file': summary_filename,
        'summary_entry_mainfile': entry_filename,
        'problem_uploads': detailed_summary['problem_uploads'],
        'uploads': compact_results,
    }


def _build_summary_entry_data(
    detailed_summary: dict, workflow_id: str, summary_filename: str
) -> dict:
    """Build the `data` section of the summary entry from the detailed summary.

    The section follows `ReprocessingSummary`. It repeats the statistics of the
    report but none of the log messages; entries are only listed if the report
    lists them.
    """
    uploads = []
    for upload_id, upload in detailed_summary['uploads'].items():
        stats = upload['stats']
        upload_data = {
            'upload_id': upload_id,
            'upload_name': upload['upload_name'],
            'status': upload['status'],
            'total_entries': stats['total_entries'],
            'successful': stats['successful'],
            'failed': stats['failed'],
            'unprocessed': stats['unprocessed'],
            'n_critical': stats['total_critical'],
            'n_errors': stats['total_errors'],
            'n_warnings': stats['total_warnings'],
            'n_info': stats['total_info'],
            'n_debug': stats['total_debug'],
        }
        kibana = upload.get('kibana', {})
        if 'query' in kibana:
            upload_data['kibana_query'] = kibana['query']
        if 'url' in kibana:
            upload_data['kibana_url'] = kibana['url']
        if 'entries' in upload:
            upload_data['entry_summaries'] = [
                {
                    'entry_id': entry['entry_id'],
                    'entry_name': entry['entry_name'],
                    'mainfile': entry['mainfile'],
                    'parser': entry['parser'],
                    'status': entry['status'],
                    'n_critical': entry['log_stats']['CRITICAL'],
                    'n_errors': entry['log_stats']['ERROR'],
                    'n_warnings': entry['log_stats']['WARNING'],
                    'processing_errors': entry['processing_errors'],
                }
                for entry in upload['entries']
            ]
        uploads.append(upload_data)
    return {
        'm_def': SUMMARY_SECTION_DEF,
        'workflow_id': workflow_id,
        'mode': detailed_summary['mode'],
        'total_entries': detailed_summary['total_entries'],
        'report_file': summary_filename,
        'problem_uploads': detailed_summary['problem_uploads'],
        'upload_summaries': uploads,
    }


def _get_or_create_summary_upload(user_id: str) -> Upload:
    """Return the dedicated reprocessing upload for a user, creating it if needed.

    A single run can span several uploads, so its summary belongs to a dedicated
    location rather than one of the reprocessed uploads. Upload files are permanent,
    whereas the action-instance storage is pruned over time, which is why the summary
    is persisted as an upload artifact. Summaries are collected in one upload per
    initiating user, named ``SUMMARY_UPLOAD_NAME``.
    """
    summary_upload = Upload.objects(
        main_author=user_id, upload_name=SUMMARY_UPLOAD_NAME
    ).first()
    if summary_upload is None:
        user = datamodel.User.get(user_id=user_id)
        summary_upload = Upload.create(
            main_author=user, upload_name=SUMMARY_UPLOAD_NAME
        )
    if not StagingUploadFiles.exists_for(summary_upload.upload_id):
        StagingUploadFiles(summary_upload.upload_id, create=True)
    return summary_upload


def _get_summary_config() -> tuple[int | None, str]:
    """Read summary settings (entry threshold, Kibana base URL) from the entry point."""
    entry_point = config.get_plugin_entry_point(ACTION_ENTRY_POINT_ID)
    return entry_point.summary_entry_threshold, entry_point.kibana_base_url


def _read_entry_logs(upload: Upload, entry: Entry) -> tuple[list, list, str]:
    """Read processing logs, processing errors and the title from an entry's archive.

    Returns empty lists and an empty title when the archive is missing or unreadable
    (e.g. an entry that was dropped during reprocessing because its mainfile no
    longer matched a parser).
    """
    try:
        with upload.upload_files.read_archive(entry.entry_id) as archive:
            entry_archive = archive[entry.entry_id]
            logs = entry_archive.get('processing_logs', []) or []
            metadata = entry_archive.get('metadata', {})
            processing_errors = metadata.get('processing_errors', []) or []
            entry_name = metadata.get('entry_name') or ''
    except (ArchiveError, KeyError, FileNotFoundError):
        logger.warning('could not read archive', entry_id=entry.entry_id)
        return [], [], ''
    return list(logs), list(processing_errors), entry_name


def _count_logs_by_level(logs: list) -> dict[str, int]:
    """Count logs by their level field, defaulting non-dict logs to INFO."""
    counts = {level: 0 for level in LOG_LEVELS}
    for log in logs:
        level = log.get('level', 'INFO') if isinstance(log, dict) else 'INFO'
        if level in counts:
            counts[level] += 1
    return counts


def _extract_high_priority_logs(logs: list, entry_id: str) -> list[dict]:
    """Extract high-priority logs (CRITICAL, ERROR) with their indices.

    The returned logs are sorted by severity (CRITICAL first, then ERROR)
    and carry their position in the entry's chronological processing logs, to find
    the message and its context on the entry.
    """
    level_priority = {'CRITICAL': 0, 'ERROR': 1}
    high_priority_logs = [
        {
            'level': log['level'],
            'event': log.get('event', ''),
            'entry_id': entry_id,
            'index': idx,
            'timestamp': log.get('timestamp', ''),
        }
        for idx, log in enumerate(logs)
        if isinstance(log, dict) and log.get('level') in level_priority
    ]
    high_priority_logs.sort(key=lambda log: level_priority[log['level']])
    return high_priority_logs


def _build_entry_summary(upload: Upload, entry: Entry) -> dict:
    """Read processing logs from archive and build entry summary with metadata."""
    logs, processing_errors, entry_name = _read_entry_logs(upload, entry)
    return {
        'entry_id': entry.entry_id,
        'entry_name': entry_name,
        'mainfile': entry.mainfile or '',
        'parser': entry.parser_name or '',
        'status': entry.process_status,
        'log_stats': _count_logs_by_level(logs),
        'high_priority_logs': _extract_high_priority_logs(logs, entry.entry_id),
        'processing_errors': processing_errors,
    }


def _upload_stats(
    upload: Upload,
    successful_entries: int,
    failed_entries: int,
    log_totals: dict[str, int],
) -> dict:
    """Assemble upload-level statistics from entry counts and aggregated log levels."""
    return {
        'total_entries': upload.total_entries_count,
        'successful': successful_entries,
        'failed': failed_entries,
        'unprocessed': upload.total_entries_count - successful_entries - failed_entries,
        'total_errors': log_totals['ERROR'],
        'total_warnings': log_totals['WARNING'],
        'total_info': log_totals['INFO'],
        'total_debug': log_totals['DEBUG'],
        'total_critical': log_totals['CRITICAL'],
    }


def _build_full_upload_summary(
    upload: Upload, successful_entries: int, failed_entries: int
) -> dict:
    """Full per-entry summary for uploads below the entry threshold."""
    entries = [
        _build_entry_summary(upload, entry)
        for entry in upload.entries_sublist(0, upload.total_entries_count)
    ]
    log_totals = {
        level: sum(entry['log_stats'][level] for entry in entries)
        for level in LOG_LEVELS
    }
    return {
        'upload_name': upload.upload_name or '',
        'status': upload.process_status,
        'stats': _upload_stats(upload, successful_entries, failed_entries, log_totals),
        'entries': entries,
    }


def _build_kibana_upload_summary(
    upload: Upload,
    successful_entries: int,
    failed_entries: int,
    workflow_id: str,
    kibana_base_url: str,
) -> dict:
    """Aggregate-only summary for large uploads, deferring log inspection to Kibana.

    Log-level counts are aggregated from the archives, but the (potentially huge)
    per-entry log arrays are not retained; those are what make the JSON unmanageable
    at scale, so they are left for Kibana.
    """
    log_totals = {level: 0 for level in LOG_LEVELS}
    for entry in upload.entries_sublist(0, upload.total_entries_count):
        logs, _, _ = _read_entry_logs(upload, entry)
        for level, count in _count_logs_by_level(logs).items():
            log_totals[level] += count
    return {
        'upload_name': upload.upload_name or '',
        'status': upload.process_status,
        'stats': _upload_stats(upload, successful_entries, failed_entries, log_totals),
        'kibana': _build_kibana_pointer(upload.upload_id, workflow_id, kibana_base_url),
    }


def _build_kibana_pointer(
    upload_id: str, workflow_id: str, kibana_base_url: str
) -> dict:
    """Build a Kibana Discover pointer (index, KQL query, optional deep link)."""
    query = f'nomad.upload_id:"{upload_id}"'
    pointer = {
        'index': KIBANA_LOG_INDEX,
        'query': query,
        'workflow_id': workflow_id,
    }
    if kibana_base_url:
        rison = f"(query:(language:kuery,query:'{query}'))"
        pointer['url'] = (
            f'{kibana_base_url.rstrip("/")}/app/discover#/?_a={quote(rison, safe="")}'
        )
    return pointer
