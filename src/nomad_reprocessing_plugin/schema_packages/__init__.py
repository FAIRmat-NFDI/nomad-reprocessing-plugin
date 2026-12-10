from nomad.config.models.plugins import SchemaPackageEntryPoint


class ReprocessingSummaryEntryPoint(SchemaPackageEntryPoint):
    """Entry point of the schema package for reprocessing summary entries."""

    def load(self):
        from nomad_reprocessing_plugin.schema_packages.summary import m_package

        return m_package


reprocessing_summary_entry_point = ReprocessingSummaryEntryPoint(
    name='ReprocessingSummary',
    description='Schema of the summary entry written by a reprocessing run.',
)
