from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from nomad_reprocessing_plugin.actions.reprocess_uploads_action.activities import (
        build_reprocess_summary,
        reprocess_upload,
    )
    from nomad_reprocessing_plugin.actions.reprocess_uploads_action.models import (
        BuildReprocessSummaryInput,
        ReprocessSingleUploadInput,
        ReprocessUploadsWorkflowInput,
    )


@workflow.defn
class ReprocessUploadsWorkflow:
    @workflow.run
    async def run(self, data: ReprocessUploadsWorkflowInput) -> dict:
        retry_policy = RetryPolicy(
            maximum_attempts=3,
        )

        selections = data.target_entry_ids
        if selections is None:
            selections = {upload_id: None for upload_id in data.target_upload_ids or []}

        summary_selections: dict[str, list[str] | None] = {}
        for upload_id, entry_ids in selections.items():
            affected_entry_ids = await workflow.execute_activity(
                reprocess_upload,
                ReprocessSingleUploadInput(
                    upload_id=upload_id,
                    user_id=data.user_id,
                    entry_ids=entry_ids,
                ),
                start_to_close_timeout=timedelta(hours=24),
                retry_policy=retry_policy,
            )

            summary_selections[upload_id] = affected_entry_ids

        summary = await workflow.execute_activity(
            build_reprocess_summary,
            BuildReprocessSummaryInput(
                user_id=data.user_id,
                workflow_id=workflow.info().workflow_id,
                upload_ids=list(selections),
                target_entry_ids=summary_selections
                if data.target_entry_ids is not None
                else None,
            ),
            start_to_close_timeout=timedelta(hours=24),
            retry_policy=retry_policy,
        )
        return summary
