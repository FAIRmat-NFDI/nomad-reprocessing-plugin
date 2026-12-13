"""Schema of the summary entry that a reprocessing run writes next to its report."""

from nomad.datamodel.data import ArchiveSection, Schema
from nomad.metainfo import Quantity, SchemaPackage, Section, SubSection

m_package = SchemaPackage()


class EntrySummary(ArchiveSection):
    """Outcome of the reprocessing for one entry of a target upload."""

    m_def = Section(label_quantity='label')

    entry_id = Quantity(type=str, description='Id of the entry.')
    entry_name = Quantity(type=str, description='Title of the entry.')
    label = Quantity(
        type=str,
        description='Title of the entry, else its id. Labels the entry in the GUI.',
    )
    mainfile = Quantity(type=str, description='Path of the entry mainfile.')
    parser = Quantity(type=str, description='Name of the parser stored on the entry.')
    status = Quantity(
        type=str,
        description="""
        Process status of the entry after the run. `READY` means the entry was not
        processed.
        """,
    )
    n_critical = Quantity(type=int, description='Number of critical log messages.')
    n_errors = Quantity(type=int, description='Number of error log messages.')
    n_warnings = Quantity(type=int, description='Number of warning log messages.')
    processing_errors = Quantity(
        type=str,
        shape=['*'],
        description='Error messages recorded for the processing of the entry.',
    )

    def normalize(self, archive, logger) -> None:
        """Label the entry by its title, or by its id when it has none."""
        super().normalize(archive, logger)
        self.label = self.entry_name or self.entry_id


class UploadSummary(ArchiveSection):
    """Outcome of the reprocessing for one target upload."""

    m_def = Section(label_quantity='label')

    upload_id = Quantity(type=str, description='Id of the reprocessed upload.')
    upload_name = Quantity(type=str, description='Title of the reprocessed upload.')
    label = Quantity(
        type=str,
        description='Title of the upload, else its id. Labels the upload in the GUI.',
    )
    status = Quantity(
        type=str, description='Process status of the upload after the run.'
    )
    total_entries = Quantity(type=int, description='Number of entries in the upload.')
    successful = Quantity(
        type=int, description='Number of entries processed successfully.'
    )
    failed = Quantity(
        type=int, description='Number of entries whose processing failed.'
    )
    unprocessed = Quantity(
        type=int, description='Number of entries that were not processed.'
    )
    n_critical = Quantity(type=int, description='Number of critical log messages.')
    n_errors = Quantity(type=int, description='Number of error log messages.')
    n_warnings = Quantity(type=int, description='Number of warning log messages.')
    n_info = Quantity(type=int, description='Number of info log messages.')
    n_debug = Quantity(type=int, description='Number of debug log messages.')
    kibana_query = Quantity(
        type=str,
        description='Kibana query for the logs of the upload, for runs above the entry threshold.',
    )
    kibana_url = Quantity(
        type=str,
        description='Link to that query in Kibana, if the deployment configures a Kibana URL.',
    )

    entry_summaries = SubSection(
        section_def=EntrySummary,
        repeats=True,
        description='One section per entry, for runs up to the entry threshold.',
    )

    def normalize(self, archive, logger) -> None:
        """Label the upload by its title, or by its id when it has none."""
        super().normalize(archive, logger)
        self.label = self.upload_name or self.upload_id


class ReprocessingSummary(Schema):
    """Results of one run of the reprocessing action."""

    workflow_id = Quantity(type=str, description='Id of the run.')
    mode = Quantity(
        type=str,
        description="""
        `full` if the report holds one block per entry, `kibana` if the run exceeded
        the entry threshold and only aggregate statistics are kept.
        """,
    )
    total_entries = Quantity(
        type=int, description='Number of entries over all target uploads.'
    )
    report_file = Quantity(
        type=str,
        description='Name of the detailed report file in the same upload.',
    )
    problem_uploads = Quantity(
        type=str,
        shape=['*'],
        description='Ids of the uploads that failed or have unprocessed entries.',
    )

    upload_summaries = SubSection(
        section_def=UploadSummary,
        repeats=True,
        description='One section per target upload.',
    )


m_package.__init_metainfo__()
