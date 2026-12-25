import pathlib

import pytest

from jobs import conform


def test_the_repo_pipeline_spec_declares_an_audit_the_job_can_build():
    spec = conform.load_pipeline_spec(pathlib.Path(__file__).parent.parent / 'pipeline.yml')

    audit = conform.declared_audit(spec)

    assert audit.grain == ('animal_key', 'event_at', 'event_type')
    assert [assertion.name for assertion in audit.assertions] == ['grain_unique[animal_key, event_at, event_type]', 'rows_arrived']


def test_a_staged_directory_with_no_enabled_source_is_refused(tmp_path: pathlib.Path):
    (tmp_path / 'austin.yml').write_text('source_id: animal.austin\nenabled: false\n')

    with pytest.raises(conform.NoEnabledSourceError):
        conform.load_source_specs(tmp_path)
