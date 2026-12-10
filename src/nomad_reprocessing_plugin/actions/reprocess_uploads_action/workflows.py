from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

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

        for upload_id in data.target_upload_ids:
            await workflow.execute_activity(
                reprocess_upload,
                ReprocessSingleUploadInput(upload_id=upload_id),
                start_to_close_timeout=timedelta(hours=24),
                retry_policy=retry_policy,
            )

        summary = await workflow.execute_activity(
            build_reprocess_summary,
            BuildReprocessSummaryInput(
                user_id=data.user_id,
                workflow_id=workflow.info().workflow_id,
                upload_ids=data.target_upload_ids,
            ),
            start_to_close_timeout=timedelta(hours=24),
            retry_policy=retry_policy,
        )
        # The summary is written by now; fail the run so that the action history
        # does not show uploads that failed or were left unprocessed as a success.
        if summary['problem_uploads']:
            raise ApplicationError(
                'Reprocessing failed or left entries unprocessed for upload(s): '
                + ', '.join(summary['problem_uploads'])
                + f'. See {summary["summary_file"]}.',
                non_retryable=True,
            )
        return summary
