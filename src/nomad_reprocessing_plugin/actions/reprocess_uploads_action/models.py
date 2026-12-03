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
            'appears under that upload in the action history. Not a reprocess target '
            'and not used to store the summary.'
        ),
    )
    user_id: str = Field(
        ..., description='Unique identifier for the user who initiated the workflow.'
    )
    target_upload_ids: list[str] | None = Field(
        default=None,
        description='List of upload identifiers to reprocess one by one. Can be provided as a Python list or comma-separated string.',
    )
    target_entry_ids: dict[str, list[str] | None] | None = Field(
        default=None,
        description='Entry IDs grouped by upload ID. Each ID selects its mainfile, including parent and child entries. None or an empty list reprocesses the whole upload. Alternative to target_upload_ids.',
    )

    @field_validator('target_upload_ids', mode='before')
    @classmethod
    def validate_target_upload_ids(cls, v):
        """Parse target_upload_ids from either list or comma-separated string."""
        return None if v is None else parse_upload_id_list(v)

    @model_validator(mode='after')
    def validate_targets(self):
        """Require one target mode and deduplicate nonblank entry selections."""
        if (self.target_upload_ids is None) == (self.target_entry_ids is None):
            raise ValueError('Provide either target_upload_ids or target_entry_ids.')
        if self.target_entry_ids is not None:
            for upload_id, entry_ids in self.target_entry_ids.items():
                if not upload_id.strip() or any(
                    not entry_id.strip() for entry_id in entry_ids or []
                ):
                    raise ValueError('Upload and entry IDs must not be blank.')
            self.target_entry_ids = {
                upload_id: list(dict.fromkeys(entry_ids)) if entry_ids else None
                for upload_id, entry_ids in self.target_entry_ids.items()
            }
        return self


class ReprocessSingleUploadInput(BaseModel):
    """Input model for reprocessing a single upload."""

    upload_id: str = Field(..., description='Unique identifier for the upload.')
    user_id: str = Field(
        ..., description='Initiating user whose upload write access is checked.'
    )
    entry_ids: list[str] | None = None

    @field_validator('entry_ids')
    @classmethod
    def normalize_entry_ids(cls, entry_ids):
        """Treat empty entry lists as whole-upload requests."""
        return entry_ids or None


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
    target_entry_ids: dict[str, list[str] | None] | None = Field(
        default=None,
        description='Affected entry IDs grouped by upload ID, including all entries of selected mainfiles. None selects whole uploads.',
    )

    @field_validator('target_entry_ids')
    @classmethod
    def normalize_target_entry_ids(cls, selections):
        """Summarize the whole upload for either None or an empty entry list."""
        if selections is None:
            return None
        return {
            upload_id: entry_ids or None for upload_id, entry_ids in selections.items()
        }

    @field_validator('upload_ids', mode='before')
    @classmethod
    def validate_upload_ids(cls, v):
        """Parse upload_ids from either list or comma-separated string."""
        return parse_upload_id_list(v)
