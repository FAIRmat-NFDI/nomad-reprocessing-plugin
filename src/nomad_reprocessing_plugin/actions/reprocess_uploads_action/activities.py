import asyncio
import json
from urllib.parse import quote

from nomad import datamodel
from nomad.archive.storage import ArchiveError
from nomad.config import config
from nomad.files import StagingUploadFiles
from nomad.processing.base import ProcessStatus
from nomad.processing.data import Entry, Upload
from nomad.utils.structlogging import get_logger
from temporalio import activity
from temporalio.exceptions import ApplicationError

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

# Name of the dedicated upload that collects reprocessing summaries. One such upload
# per initiating user holds every run's summary artifact.
SUMMARY_UPLOAD_NAME = 'Reprocessing summaries'

LOG_LEVELS = ('ERROR', 'WARNING', 'INFO', 'DEBUG', 'CRITICAL')


@activity.defn
async def reprocess_upload(data: ReprocessSingleUploadInput) -> list[str] | None:
    """Authorize and reprocess whole uploads or the mainfiles selected by entry IDs.

    Return None for a whole upload. Otherwise return all affected entry IDs from
    before and after processing, including parents, children, and vanished entries.
    """
    from nomad.app.v1.routers.uploads.utils import is_user_upload_writer

    if not data.user_id.strip():
        raise ApplicationError(
            'Reprocessing requires an initiating user.', non_retryable=True
        )
    upload = Upload.get(data.upload_id)
    user = datamodel.User.get(user_id=data.user_id)
    if user is None or not is_user_upload_writer(upload, user):
        raise ApplicationError(
            'No write access to the target upload.', non_retryable=True
        )
    mainfiles = None
    affected_entry_ids: set[str] = set()
    if data.entry_ids is None:
        upload.process_upload()
    else:
        entry_ids = list(set(data.entry_ids))
        entries = _get_upload_entries(upload, entry_ids)
        if len(entries) != len(entry_ids):
            raise ApplicationError(
                'Selected entries must belong to the target upload.', non_retryable=True
            )
        mainfiles = list({entry.mainfile for entry in entries})
        if any(not upload.upload_files.raw_isfile(path) for path in mainfiles):
            raise ApplicationError(
                'Selected entry mainfiles must exist.',
                non_retryable=True,
            )
        affected_entry_ids = set(entry_ids) | {
            entry.entry_id
            for entry in Entry.objects(upload_id=data.upload_id, mainfile__in=mainfiles)
        }
        upload.process_upload(path_filter=mainfiles)
    while True:
        await asyncio.sleep(5)
        upload = Upload.get(data.upload_id)
        logger.info(
            'reprocessing progress: upload_id: %s, %s/%s entries processed, '
            '%s failures.',
            data.upload_id,
            upload.processed_entries_count,
            upload.total_entries_count,
            upload.failed_entries_count,
        )
        if upload.process_status in ProcessStatus.STATUSES_COMPLETED:
            if mainfiles is None:
                return None
            affected_entry_ids.update(
                entry.entry_id
                for entry in Entry.objects(
                    upload_id=data.upload_id, mainfile__in=mainfiles
                )
            )  # updates with newly created or removed child entries
            break
    if data.entry_ids is not None and not affected_entry_ids:
        raise ApplicationError(
            'Selected-mainfile processing returned no affected entry IDs.',
            non_retryable=True,
        )
    return list(affected_entry_ids)


@activity.defn
async def build_reprocess_summary(data: BuildReprocessSummaryInput) -> dict:
    """Build summary payload after all uploads have been reprocessed.

    Creates both a detailed summary (saved to file) and a compact summary (returned).
    Below ``summary_entry_threshold`` total entries the detailed summary holds full
    per-entry metadata and chronological logs. Above it, the per-entry logs would make
    the file unmanageable, so the summary keeps only aggregate statistics plus a Kibana
    pointer and the logs are inspected in Kibana instead.
    """
    threshold, kibana_base_url = _get_summary_config()

    uploads = [Upload.get(upload_id) for upload_id in data.upload_ids]
    selections = data.target_entry_ids
    total_entries = sum(
        upload.total_entries_count
        if selections is None or selections[upload.upload_id] is None
        else len(set(selections[upload.upload_id]))
        for upload in uploads
    )
    defer_to_kibana = total_entries > threshold

    detailed_summary: dict = {
        'mode': 'kibana' if defer_to_kibana else 'full',
        'total_entries': total_entries,
        'uploads': {},
    }
    compact_results: list[dict] = []
    total_failures = 0
    if selections is not None:
        detailed_summary['target_entry_ids'] = selections

    for upload in uploads:
        entry_ids = selections[upload.upload_id] if selections is not None else None
        if entry_ids is not None:
            entry_ids = list(set(entry_ids))
        if entry_ids is None:
            successful_entries = (
                upload.processed_entries_count - upload.failed_entries_count
            )
            failed_entries = upload.failed_entries_count
        else:
            successful_entries = sum(
                entry.process_status == ProcessStatus.SUCCESS
                for entry in _get_upload_entries(upload, entry_ids)
            )
            failed_entries = len(entry_ids) - successful_entries
        total_failures += failed_entries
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
                    entry_ids=entry_ids,
                )
            )
        else:
            detailed_summary['uploads'][upload.upload_id] = _build_full_upload_summary(
                upload, successful_entries, failed_entries, entry_ids
            )

    summary_upload = _get_or_create_summary_upload(data.user_id)
    summary_filename = f'reprocessing_summary_{data.workflow_id}.json'
    with summary_upload.staging_upload_files.raw_file(
        summary_filename, 'wt'
    ) as summary_file:
        json.dump(detailed_summary, summary_file, indent=2)

    # Also record the run as a searchable entry: a metadata-only archive file whose
    # standard EntryMetadata makes the run queryable by which uploads it touched.
    # `references` holds the reprocessed upload ids; `comment` carries compact stats
    # and points back to the detailed artifact.
    entry_filename = f'reprocessing_summary_{data.workflow_id}.archive.json'
    entry_archive = {
        'metadata': {
            'entry_name': f'Reprocessing {data.workflow_id}',
            'references': list(data.upload_ids),
            'comment': (
                f'{len(uploads)} upload(s), {total_entries} entries, '
                f'{total_failures} failures; mode={detailed_summary["mode"]}; '
                f'details: {summary_filename}'
            ),
        }
    }
    with summary_upload.staging_upload_files.raw_file(
        entry_filename, 'wt'
    ) as entry_file:
        json.dump(entry_archive, entry_file, indent=2)
    summary_upload.process_upload(path_filter=entry_filename)
    # Finish summary processing before returning; sequential runs can share this upload.
    while summary_upload.process_status not in ProcessStatus.STATUSES_COMPLETED:
        await asyncio.sleep(5)
        summary_upload = Upload.get(summary_upload.upload_id)

    logger.info(
        'reprocessing summary written: upload_id: %s, file: %s, entry: %s',
        summary_upload.upload_id,
        summary_filename,
        entry_filename,
    )
    result = {
        'summary_upload_id': summary_upload.upload_id,
        'summary_file': summary_filename,
        'summary_entry_mainfile': entry_filename,
        'uploads': compact_results,
    }
    if selections is not None:
        result['failed_entries'] = total_failures
    return result


def _get_upload_entries(upload: Upload, entry_ids: list[str] | None) -> list[Entry]:
    """Read only the selected entries, or all entries when entry_ids is None, from
    the given upload."""
    if entry_ids is None:
        return list(upload.entries_sublist(0, upload.total_entries_count))
    return list(Entry.objects(upload_id=upload.upload_id, entry_id__in=entry_ids))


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


def _get_summary_config() -> tuple[int, str]:
    """Read summary settings (entry threshold, Kibana base URL) from the entry point."""
    entry_point = config.get_plugin_entry_point(ACTION_ENTRY_POINT_ID)
    return entry_point.summary_entry_threshold, entry_point.kibana_base_url


def _read_entry_logs(upload: Upload, entry: Entry) -> tuple[list, list]:
    """Read processing logs and processing errors from an entry's archive.

    Returns empty lists when the archive is missing or unreadable (e.g. an entry that
    was dropped during reprocessing because its mainfile no longer matched a parser).
    """
    try:
        with upload.upload_files.read_archive(entry.entry_id) as archive:
            entry_archive = archive[entry.entry_id]
            logs = entry_archive.get('processing_logs', []) or []
            metadata = entry_archive.get('metadata', {})
            processing_errors = metadata.get('processing_errors', []) or []
    except (ArchiveError, KeyError, FileNotFoundError):
        logger.warning('could not read archive for entry %s', entry.entry_id)
        return [], []
    return list(logs), list(processing_errors)


def _count_logs_by_level(logs: list) -> dict[str, int]:
    """Count logs by their level field, defaulting non-dict logs to INFO."""
    counts = {level: 0 for level in LOG_LEVELS}
    for log in logs:
        level = log.get('level', 'INFO') if isinstance(log, dict) else 'INFO'
        if level in counts:
            counts[level] += 1
    return counts


def _extract_high_priority_logs(logs: list, entry_id: str) -> list[dict]:
    """Extract high-priority logs (CRITICAL, ERROR, WARNING, DEBUG) with their indices.

    The returned logs are sorted by severity (CRITICAL first, then ERROR, WARNING,
    DEBUG) and carry the array index into the entry's chronological ``logs`` for quick
    navigation.
    """
    level_priority = {'CRITICAL': 0, 'ERROR': 1, 'WARNING': 2, 'DEBUG': 3}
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
    logs, processing_errors = _read_entry_logs(upload, entry)
    return {
        'entry_id': entry.entry_id,
        'mainfile': entry.mainfile or '',
        'parser': entry.parser_name or '',
        'status': entry.process_status,
        'log_stats': _count_logs_by_level(logs),
        'high_priority_logs': _extract_high_priority_logs(logs, entry.entry_id),
        'processing_errors': processing_errors,
        'logs': logs,  # Keep in chronological order
    }


def _upload_stats(
    total_entries: int,
    successful_entries: int,
    failed_entries: int,
    log_totals: dict[str, int],
) -> dict:
    """Assemble upload-level statistics from entry counts and aggregated log levels."""
    return {
        'total_entries': total_entries,
        'successful': successful_entries,
        'failed': failed_entries,
        'total_errors': log_totals['ERROR'],
        'total_warnings': log_totals['WARNING'],
        'total_info': log_totals['INFO'],
        'total_debug': log_totals['DEBUG'],
        'total_critical': log_totals['CRITICAL'],
    }


def _build_full_upload_summary(
    upload: Upload,
    successful_entries: int,
    failed_entries: int,
    entry_ids: list[str] | None = None,
) -> dict:
    """Full per-entry summary for uploads below the entry threshold."""
    entries = [
        _build_entry_summary(upload, entry)
        for entry in _get_upload_entries(upload, entry_ids)
    ]
    if entry_ids is not None:
        found_ids = {entry['entry_id'] for entry in entries}
        entries.extend(
            {
                'entry_id': entry_id,
                'mainfile': '',
                'parser': '',
                'status': 'MISSING',
                'log_stats': dict.fromkeys(LOG_LEVELS, 0),
                'processing_errors': ['Entry disappeared during reprocessing.'],
                'logs': [],
                'high_priority_logs': [],
            }
            for entry_id in entry_ids
            if entry_id not in found_ids
        )
    log_totals = {
        level: sum(entry['log_stats'][level] for entry in entries)
        for level in LOG_LEVELS
    }
    return {
        'status': upload.process_status,
        'stats': _upload_stats(
            len(entry_ids) if entry_ids is not None else upload.total_entries_count,
            successful_entries,
            failed_entries,
            log_totals,
        ),
        'entries': entries,
    }


def _build_kibana_upload_summary(  # noqa: PLR0913
    upload: Upload,
    successful_entries: int,
    failed_entries: int,
    workflow_id: str,
    kibana_base_url: str,
    *,
    entry_ids: list[str] | None = None,
) -> dict:
    """Aggregate-only summary for large uploads, deferring log inspection to Kibana.

    Log-level counts are aggregated from the archives, but the (potentially huge)
    per-entry log arrays are not retained; those are what make the JSON unmanageable
    at scale, so they are left for Kibana.
    """
    log_totals = {level: 0 for level in LOG_LEVELS}
    for entry in _get_upload_entries(upload, entry_ids):
        logs, _ = _read_entry_logs(upload, entry)
        for level, count in _count_logs_by_level(logs).items():
            log_totals[level] += count
    return {
        'status': upload.process_status,
        'stats': _upload_stats(
            len(entry_ids) if entry_ids is not None else upload.total_entries_count,
            successful_entries,
            failed_entries,
            log_totals,
        ),
        'kibana': _build_kibana_pointer(
            upload.upload_id, workflow_id, kibana_base_url, entry_ids
        ),
    }


def _build_kibana_pointer(
    upload_id: str,
    workflow_id: str,
    kibana_base_url: str,
    entry_ids: list[str] | None = None,
) -> dict:
    """Build a Kibana Discover pointer (index, KQL query, optional deep link)."""
    query = f'nomad.upload_id:"{upload_id}"'
    if entry_ids is not None:
        entry_filter = ' OR '.join(json.dumps(entry_id) for entry_id in entry_ids)
        query += f' and nomad.entry_id:({entry_filter})'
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
