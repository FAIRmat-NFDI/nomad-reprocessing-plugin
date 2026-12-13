from pydantic import BaseModel, Field, field_validator, model_validator


def parse_upload_id_list(value: str | list[str]) -> list[str]:
    """Parse upload IDs from either a Python list or comma-separated string.

    Args:
        value: Either a list of upload IDs or a comma-separated string

    Returns:
        List of upload ID strings with whitespace trimmed and empty strings filtered

    Examples:
        >>> parse_upload_id_list(['id1', 'id2'])
        ['id1', 'id2']
        >>> parse_upload_id_list('id1, id2, id3')
        ['id1', 'id2', 'id3']
        >>> parse_upload_id_list('id1,,,id2')
        ['id1', 'id2']
        >>> parse_upload_id_list(['id1,,,,'])
        ['id1']
    """
    if isinstance(value, str):
        # Split comma-separated string and filter empty items
        return [
            upload_id.strip() for upload_id in value.split(',') if upload_id.strip()
        ]

    # Handle list case - filter empty items and split by comma
    result = []
    for item in value:
        if isinstance(item, str):
            # Skip empty or whitespace-only items (e.g., from GUI errors)
            if not item.strip():
                continue
            # Split each string item by comma in case it contains multiple IDs
            result.extend(
                [
                    upload_id.strip()
                    for upload_id in item.split(',')
                    if upload_id.strip()
                ]
            )
        else:
            # Non-string items - just include them as-is (should not happen, but be safe)
            result.append(item)

    return result


class ReprocessUploadsWorkflowInput(BaseModel):
    """Input model for reprocessing multiple uploads."""

    upload_id: str | None = Field(
        default=None,
        description=(
            'Optional context upload the run is associated with. The GUI auto-fills '
            'it from the project when the action is launched there, so the run '
            'appears under that upload in the action history. Leave it empty to file '
            'the run under your Reprocessing summaries project. Not a reprocess '
            'target and not used to store the summary.'
        ),
    )
    user_id: str = Field(
        ..., description='Unique identifier for the user who initiated the workflow.'
    )
    target_upload_ids: list[str] = Field(
        ...,
        description='List of upload identifiers to reprocess one by one. Can be provided as a Python list or comma-separated string.',
    )

    @field_validator('target_upload_ids', mode='before')
    @classmethod
    def validate_target_upload_ids(cls, v):
        """Parse target_upload_ids from either list or comma-separated string."""
        return parse_upload_id_list(v)

    @model_validator(mode='after')
    def default_upload_id(self):
        """File a run without context upload under the user's summaries upload.

        The action history lists a run under the `upload_id` it was started with,
        so without a default the run belongs to no project.
        """
        if not self.upload_id:
            from nomad_reprocessing_plugin.actions.reprocess_uploads_action import (
                activities,
            )

            summary_upload = activities._get_or_create_summary_upload(self.user_id)
            self.upload_id = summary_upload.upload_id
        return self


class ReprocessSingleUploadInput(BaseModel):
    """Input model for reprocessing a single upload."""

    upload_id: str = Field(..., description='Unique identifier for the upload.')


class BuildReprocessSummaryInput(BaseModel):
    """Input model for building the reprocessing summary payload."""

    user_id: str = Field(
        ...,
        description=(
            'User that owns the dedicated reprocessing upload where the summary '
            'artifact is persisted.'
        ),
    )
    workflow_id: str = Field(
        ..., description='Workflow identifier used to name the summary JSON file.'
    )
    upload_ids: list[str] = Field(
        ...,
        description='List of upload identifiers that were reprocessed. Can be provided as a Python list or comma-separated string.',
    )

    @field_validator('upload_ids', mode='before')
    @classmethod
    def validate_upload_ids(cls, v):
        """Parse upload_ids from either list or comma-separated string."""
        return parse_upload_id_list(v)
