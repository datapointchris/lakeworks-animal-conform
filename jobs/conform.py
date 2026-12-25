"""Conform every shelter feed into the domain event model.

Sources disagree on shape, grain and vocabulary. This module holds no branch that names a source:
each difference is data, as a `shape` and a `mapping` in the source's spec or a row in a vocabulary
table. README.md, in its section on this file, says why.

The shape dispatch in `conform_source` is the one piece of genuine code. A `shape` value that
`Shape` does not declare raises `ValueError` when the spec is read, and a member with no `match`
case raises one after the match. Neither falls through to another shape.
"""

import dataclasses as dc
import enum
import inspect
import logging
import pathlib
from collections.abc import Callable

import yaml
from pyspark.sql import Column
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as sf
from pyspark.sql import window as sw

from lakeworks import iceberg
from lakeworks import spark as lakespark

log = logging.getLogger(__name__)

EVENT_INTAKE = 'intake'
EVENT_OUTCOME = 'outcome'

UNMAPPED = '__unmapped__'
"""Vocabulary values with no mapping land here rather than becoming null, because a null is
indistinguishable from a value the source never gave. After each write, `run()` logs a warning for
each vocabulary in `VOCABULARIES`, listing each source's spelling that landed here with its event
count."""


@dc.dataclass(frozen=True)
class Vocabulary:
    """One controlled vocabulary that the job normalizes events against and reports gaps in."""

    table: str
    """The vocabulary table, spelled as in pipeline.yml's `reads` with the `{env}` placeholder."""

    raw_column: str
    """Event column holding the source's spelling."""

    out_column: str
    """Event column that the canonical value is written into."""


VOCABULARIES = (
    Vocabulary('lakeworks_{env}_platform_gold.dim_outcome_type', 'outcome_type_raw', 'outcome_type'),
    Vocabulary('lakeworks_{env}_platform_gold.dim_breed', 'breed_raw', 'breed'),
)
"""Every vocabulary `run()` normalizes and reports, declared once. A new vocabulary is an entry here
and its table in pipeline.yml's `reads`, which grants the job access to it."""


class Shape(enum.Enum):
    """How a source lays out intake and outcome relative to each other."""

    TWO_FEED = 'two_feed'
    """Separate intake and outcome datasets, joinable on a key. Austin."""

    ONE_ROW = 'one_row'
    """One row carrying both. Sonoma, Long Beach."""


class NoEnabledSourceError(Exception):
    """The staged source directory holds no spec with `enabled: true`."""


@dc.dataclass(frozen=True)
class DeclaredAudit:
    """The audit that pipeline.yml declares under `orchestration.audit.assertions`."""

    grain: tuple[str, ...]
    """Columns that identify one event, from the spec's `grain_is_unique` entry. `deduplicate` keeps
    one row per grain and the audit asserts that the grain is unique, so both read it here. A window
    coarser than the audited grain drops distinct events, and the audit still passes."""

    assertions: list[iceberg.Assertion]
    """One assertion per declared entry, in the spec's order."""


# ---------------------------------------------------------------- impure: read the world


def load_source_specs(source_dir: pathlib.Path) -> list[dict]:
    """Read every source YAML.

    Glue's `--extra-files` and EMR's `--files` both stage additional files into the job's working
    directory, so this is an ordinary local read in every deployment target. Reaching through
    PySpark's JVM handle for a Hadoop filesystem would work and is strictly more machinery for a
    file that is already on local disk.

    The Glue job's `--extra-files` default argument in `infra/main.tf` stages the artifact's
    `sources/` prefix, and README.md's section on starting from scratch says what has to be there.

    Args:
        source_dir: Directory holding one YAML per source.

    Returns:
        Parsed specs for enabled sources only.

    Raises:
        FileNotFoundError: If no directory is at `source_dir`. The message prints the path it resolved
            to and whether anything else is there, because an unstaged prefix, a different working
            directory and a file at that path all look the same here. Not defaulted to an empty list — a run
            that conforms zero sources and reports success is indistinguishable from a working one.
        NoEnabledSourceError: If the directory holds no spec with `enabled: true`, for the same
            reason.
    """
    if not source_dir.is_dir():
        found = 'a path that is not a directory' if source_dir.exists() else 'nothing'
        raise FileNotFoundError(
            f'Source spec directory {source_dir} resolves to {source_dir.resolve()}, and {found} is there. '
            f"The job definition's --extra-files (Glue) or --files (EMR) declares what is staged into the working directory."
        )

    specs = [yaml.safe_load(path.read_text()) for path in sorted(source_dir.glob('*.yml'))]
    enabled = [spec for spec in specs if spec['enabled']]
    log.info(f'loaded {len(enabled)} enabled source specs of {len(specs)} found in {source_dir}')
    if not enabled:
        raise NoEnabledSourceError(
            f'None of the {len(specs)} source specs in {source_dir} is enabled, so there is nothing to conform. '
            f'Set `enabled: true` in at least one source spec and stage it again.'
        )
    return enabled


def load_pipeline_spec(path: pathlib.Path) -> dict:
    """Read the staged pipeline.yml. Every read of the pipeline spec in the job goes through here.

    The Glue job's `--extra-files` default argument in `infra/main.tf` stages the artifact's
    `pipeline.yml` into the working directory beside `sources/`.

    Args:
        path: The staged spec.

    Returns:
        The parsed spec.

    Raises:
        FileNotFoundError: If no file is at `path`. The message prints the path it resolved to and
            whether anything else is there.
    """
    if not path.is_file():
        found = 'a path that is not a file' if path.exists() else 'nothing'
        raise FileNotFoundError(
            f'Pipeline spec {path} resolves to {path.resolve()}, and {found} is there. '
            f"The job definition's --extra-files (Glue) or --files (EMR) declares what is staged into the working directory."
        )
    return yaml.safe_load(path.read_text())


def read_catalog_table(spark: SparkSession, identifier: str) -> DataFrame:
    """Read one table from the catalog. Every catalog read in the job goes through here.

    Args:
        spark: Active session.
        identifier: The table as `database.table`.

    Returns:
        The table's rows, read lazily when an action runs.
    """
    return spark.table(identifier)


def read_bronze(spark: SparkSession, source_id: str, feed: str) -> DataFrame:
    """Read one source's bronze feed.

    Args:
        spark: Active session.
        source_id: Source identifier, e.g. `animal.austin`.
        feed: Feed name within the source, e.g. `intake`, `outcome`, `combined`.

    Returns:
        The bronze rows for that source and feed.
    """
    bronze = read_catalog_table(spark, lakespark.resolve_table('lakeworks_{env}_animal_bronze.shelter_feed'))
    return bronze.where((sf.col('source_id') == source_id) & (sf.col('feed') == feed))


# ---------------------------------------------------------------- pure: the transformation


def assertion_builders() -> dict[str, Callable[..., iceberg.Assertion]]:
    """List the `lakeworks.iceberg` functions that build an assertion, by name.

    A function counts when its return annotation is `iceberg.Assertion`. So a spec cannot declare
    one of the library's other functions, such as `maintain`.

    Returns:
        Each assertion builder, keyed by its function name.
    """
    return {
        name: function
        for name, function in inspect.getmembers(iceberg, inspect.isfunction)
        if inspect.signature(function, eval_str=True).return_annotation is iceberg.Assertion
    }


def declared_audit(pipeline_spec: dict) -> DeclaredAudit:
    """Build the audit that the pipeline spec declares.

    Each entry of `orchestration.audit.assertions` names a `lakeworks.iceberg` assertion builder. A
    bare string calls the builder with no arguments. A one-key mapping passes its list as the
    builder's positional arguments.

    Args:
        pipeline_spec: The parsed pipeline.yml.

    Returns:
        The declared assertions, and the grain that the `grain_is_unique` entry names.

    Raises:
        ValueError: If an entry names no assertion builder, or no entry is `grain_is_unique`.
    """
    builders = assertion_builders()
    grain_builder = iceberg.grain_is_unique.__name__
    grain: tuple[str, ...] | None = None
    assertions = []
    for entry in pipeline_spec['orchestration']['audit']['assertions']:
        name, arguments = (entry, []) if isinstance(entry, str) else next(iter(entry.items()))
        if name not in builders:
            raise ValueError(
                f'pipeline.yml declares the assertion {name!r} under orchestration.audit.assertions, and lakeworks.iceberg '
                f'builds no assertion of that name. It builds: {", ".join(sorted(builders))}.'
            )
        assertions.append(builders[name](*arguments))
        if name == grain_builder:
            grain = tuple(arguments)
    if grain is None:
        raise ValueError(
            f'pipeline.yml declares no {grain_builder} entry under orchestration.audit.assertions, so the job has no grain '
            f'to deduplicate events on. Add `- {grain_builder}: [<column>, ...]` naming the columns that identify one event.'
        )
    return DeclaredAudit(grain, assertions)


def project(frame: DataFrame, mapping: dict[str, str]) -> DataFrame:
    """Rename source columns to domain columns, dropping everything unmapped.

    Args:
        frame: Raw bronze rows with the source's own column names.
        mapping: Domain column name to source column name.

    Returns:
        A frame carrying only domain columns, plus the ingestion metadata every bronze row has.
    """
    projected = [sf.col(f'`{source_col}`').alias(domain_col) for domain_col, source_col in mapping.items()]
    metadata = [sf.col('_ingested_at'), sf.col('_source_run_id'), sf.col('source_id')]
    return frame.select(*projected, *metadata)


def to_events_from_two_feed(intake: DataFrame, outcome: DataFrame, join_key: str) -> DataFrame:
    """Turn separate intake and outcome feeds into one event stream.

    The join is not on the key alone. An animal can be surrendered more than once, so a naive join
    on `animal_id` produces a cross product of every intake against every outcome for that animal.
    Each outcome is matched to the most recent intake preceding it.

    Args:
        intake: Projected intake rows.
        outcome: Projected outcome rows.
        join_key: Domain column holding the source's animal identifier.

    Returns:
        One row per event, tagged with `event_type`.
    """
    intake_events = intake.withColumn('event_type', sf.lit(EVENT_INTAKE))

    # Sequence each animal's intakes so an outcome can be attributed to the visit it ended, rather
    # than to the animal as a whole.
    visit = sw.Window.partitionBy(join_key).orderBy('event_at')
    intake_sequenced = intake.withColumn('visit_seq', sf.row_number().over(visit)).select(
        sf.col(join_key), sf.col('event_at').alias('intake_at'), 'visit_seq'
    )

    matched = (
        outcome.alias('o').join(intake_sequenced.alias('i'), on=join_key, how='left').where(sf.col('i.intake_at') <= sf.col('o.event_at'))
    )
    latest_preceding = sw.Window.partitionBy(join_key, 'o.event_at').orderBy(sf.col('i.intake_at').desc())
    outcome_events = (
        matched.withColumn('rn', sf.row_number().over(latest_preceding))
        .where(sf.col('rn') == 1)
        .drop('rn', 'intake_at')
        .withColumn('event_type', sf.lit(EVENT_OUTCOME))
    )

    return intake_events.unionByName(outcome_events, allowMissingColumns=True)


def to_events_from_one_row(combined: DataFrame) -> DataFrame:
    """Split one-row-per-visit records into intake and outcome events.

    A null outcome timestamp means the animal is still in care. That must produce an intake event
    and no outcome event — emitting an outcome with a null timestamp would make every
    still-in-care animal look like a completed visit downstream.

    Args:
        combined: Projected rows carrying both intake and outcome columns.

    Returns:
        One row per event.
    """
    shared = [c for c in combined.columns if not c.startswith(('intake_', 'outcome_'))]

    intake_events = combined.select(
        *shared,
        sf.col('intake_at').alias('event_at'),
        sf.col('intake_type_raw'),
        sf.col('intake_condition_raw'),
        sf.lit(None).cast('string').alias('outcome_type_raw'),
        sf.lit(None).cast('string').alias('outcome_subtype_raw'),
        sf.lit(EVENT_INTAKE).alias('event_type'),
    )

    outcome_events = combined.where(sf.col('outcome_at').isNotNull()).select(
        *shared,
        sf.col('outcome_at').alias('event_at'),
        sf.lit(None).cast('string').alias('intake_type_raw'),
        sf.lit(None).cast('string').alias('intake_condition_raw'),
        sf.col('outcome_type_raw'),
        sf.col('outcome_subtype_raw'),
        sf.lit(EVENT_OUTCOME).alias('event_type'),
    )

    return intake_events.unionByName(outcome_events)


def normalise_vocabulary(events: DataFrame, vocabulary: DataFrame, raw_column: str, out_column: str) -> DataFrame:
    """Map a source's free-text vocabulary onto the controlled one.

    A left join, not a UDF and not a chain of `when`. The mapping is a table so a new source's
    spelling is a row, and the unmapped bucket is a query rather than a code review.

    Args:
        events: Event rows.
        vocabulary: Controlled vocabulary with `source_id`, `raw_value`, `canonical_value`.
        raw_column: Column holding the source's spelling.
        out_column: Column to write the canonical value into.

    Returns:
        Events with the canonical column added. Unmatched values become UNMAPPED, never null —
        a null is indistinguishable from a genuinely absent value.
    """
    lookup = vocabulary.select(
        sf.col('source_id'),
        sf.upper(sf.trim(sf.col('raw_value'))).alias('_raw_key'),
        sf.col('canonical_value'),
    )
    return (
        events.withColumn('_raw_key', sf.upper(sf.trim(sf.col(raw_column))))
        # Broadcast is explicit: the vocabulary is a few hundred rows and the optimizer's threshold
        # is a config, not a guarantee. This join must never become a SortMergeJoin.
        .join(sf.broadcast(lookup), on=['source_id', '_raw_key'], how='left')
        .withColumn(
            out_column,
            sf.when(sf.col(raw_column).isNull(), sf.lit(None).cast('string')).otherwise(
                sf.coalesce(sf.col('canonical_value'), sf.lit(UNMAPPED))
            ),
        )
        .drop('_raw_key', 'canonical_value')
    )


def unmapped_spellings(events: DataFrame, raw_column: str, out_column: str) -> DataFrame:
    """Count each source's spellings that the vocabulary left unmapped.

    Each row is one vocabulary row to add, so the warning that lists them is the whole fix.

    Args:
        events: Events after `normalise_vocabulary`.
        raw_column: Column holding the source's spelling.
        out_column: Column `normalise_vocabulary` wrote the canonical value into.

    Returns:
        One row per `source_id` and `raw_value` whose canonical value is UNMAPPED, with `events`
        holding how many events carry it, most frequent first.
    """
    return (
        events.where(sf.col(out_column) == UNMAPPED)
        .groupBy(sf.col('source_id'), sf.col(raw_column).alias('raw_value'))
        .agg(sf.count(sf.lit(1)).alias('events'))
        .orderBy(sf.col('events').desc(), 'source_id', 'raw_value')
    )


def surrogate_key(*columns: str) -> Column:
    """Build a stable surrogate key from natural key columns.

    A hash rather than a monotonically increasing id, because the key must be reproducible across
    reruns and across a full backfill. An incrementing id makes a backfill assign different keys to
    the same animals, which breaks every fact table that already references them.

    Args:
        *columns: Natural key columns, in a fixed order.

    Returns:
        A 64-bit key column.
    """
    return sf.xxhash64(sf.concat_ws('||', *[sf.coalesce(sf.col(c), sf.lit('')) for c in columns]))


def deduplicate(events: DataFrame, grain: tuple[str, ...]) -> DataFrame:
    """Keep the most recently ingested copy of each event.

    Sources republish. The same event arriving twice with different ingestion timestamps is normal,
    and a bronze layer that appends rather than merges is what makes it visible here.

    Args:
        events: Event rows, possibly containing duplicates.
        grain: Columns that identify one event, as `DeclaredAudit.grain` holds them.

    Returns:
        One row per grain.
    """
    latest = sw.Window.partitionBy(*grain).orderBy(sf.col('_ingested_at').desc())
    return events.withColumn('_rn', sf.row_number().over(latest)).where(sf.col('_rn') == 1).drop('_rn')


# ---------------------------------------------------------------- impure: dispatch and write


def conform_source(spark: SparkSession, spec: dict) -> DataFrame:
    """Produce the domain event stream for one source.

    Args:
        spark: Active session.
        spec: Parsed source YAML.

    Returns:
        Domain events for that source.

    Raises:
        ValueError: If the source declares a shape with no branch here. Deliberately not a
            fallthrough — a new portal platform must fail loudly rather than be silently handled as
            whichever shape happened to be written first.
    """
    mapping = spec['mapping']
    source_id = spec['source_id']
    written_shape = spec['shape']
    try:
        shape = Shape(written_shape)
    except ValueError:
        declared = ', '.join(member.value for member in Shape)
        raise ValueError(
            f'Source {source_id} declares shape {written_shape!r} in the `shape` key of its spec in '
            f'lakeworks-animal-sources. Expected one of: {declared}.'
        ) from None

    match shape:
        case Shape.TWO_FEED:
            intake = project(read_bronze(spark, source_id, 'intake'), mapping['intake'])
            outcome = project(read_bronze(spark, source_id, 'outcome'), mapping['outcome'])
            return to_events_from_two_feed(intake, outcome, spec['join_key'])
        case Shape.ONE_ROW:
            combined = project(read_bronze(spark, source_id, 'combined'), mapping['combined'])
            return to_events_from_one_row(combined)

    raise ValueError(
        f'Source {source_id} declares shape {written_shape!r} in the `shape` key of its spec, and `conform_source` '
        f'has no branch for it. Add a `case Shape.{shape.name}` to the dispatch.'
    )


def run() -> None:
    """Conform every enabled source and publish through write-audit-publish."""
    spark = lakespark.session('animal-conform')
    specs = load_source_specs(pathlib.Path('sources'))
    audit = declared_audit(load_pipeline_spec(pathlib.Path('pipeline.yml')))

    vocabulary_tables = {vocabulary: lakespark.resolve_table(vocabulary.table) for vocabulary in VOCABULARIES}
    vocabulary_rows = {vocabulary: read_catalog_table(spark, table) for vocabulary, table in vocabulary_tables.items()}

    per_source = [conform_source(spark, spec) for spec in specs]
    events = per_source[0]
    for frame in per_source[1:]:
        events = events.unionByName(frame, allowMissingColumns=True)

    events = events.withColumn('animal_key', surrogate_key('source_id', 'animal_id'))
    for vocabulary, rows in vocabulary_rows.items():
        events = normalise_vocabulary(events, rows, vocabulary.raw_column, vocabulary.out_column)
    events = deduplicate(events.withColumn('_conformed_run_id', sf.lit(lakespark.run_id())), audit.grain)

    target = lakespark.resolve_table('lakeworks_{env}_animal_silver.animal_event')

    # Every run conforms all of bronze, so the write replaces the table's rows. An append would add a
    # second copy of every event already published.
    with iceberg.write_audit_publish(spark, target, audit.assertions) as staged:
        events.writeTo(staged).options(**iceberg.run_id_options()).overwrite(sf.lit(True))

    for vocabulary, table in vocabulary_tables.items():
        unmapped = unmapped_spellings(events, vocabulary.raw_column, vocabulary.out_column).collect()
        if unmapped:
            listed = '; '.join(f'{row["source_id"]} {row["raw_value"]!r} ({row["events"]} events)' for row in unmapped)
            log.warning(
                f'{sum(row["events"] for row in unmapped)} events carry {len(unmapped)} unmapped {vocabulary.out_column} spellings: '
                f'{listed}. Add a row to {table} for each, with its source_id, the raw_value as listed and its canonical_value.'
            )


if __name__ == '__main__':
    run()
