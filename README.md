# lakeworks-animal-conform

The Glue Spark job that conforms every shelter feed into the animal domain's event model, and the
Terraform that deploys it. Shelter portals publish the same intakes and outcomes in different
shapes, grains and vocabularies. This job reads them from the bronze layer, where each feed lands
as the source published it. It makes them agree and writes one event stream to the silver layer,
the tier of cleaned, conformed tables built from bronze.

It is one part of the lakeworks platform. Each neighbor holds a part this repo does not:

- [`lakeworks-animal-sources`](https://github.com/datapointchris/lakeworks-animal-sources) declares
  each source: its portal, its shape and its column mapping. This repo reads those declarations and
  holds no code for any one source.
- [`lakeworks-platform-lib`](https://github.com/datapointchris/lakeworks-platform-lib) builds the
  Spark session and runs the write-audit-publish commit: the write lands on an Iceberg branch, is
  checked there, and is published to the table only if every check passes. The job imports it at a
  pinned tag.
- [`lakeworks-platform-core`](https://github.com/datapointchris/lakeworks-platform-core) creates the
  lake and ops buckets and the Glue databases. This repo creates only its own job, role and log
  group.
- [`terraform-aws-lakeworks-naming`](https://github.com/datapointchris/terraform-aws-lakeworks-naming)
  constructs the bucket, role, log group and job names this repo uses.

## Install

```bash
git clone https://github.com/datapointchris/lakeworks-animal-conform
cd lakeworks-animal-conform
task setup    # the job's dependencies, pyspark pinned to the Spark Glue runs, and the git hooks
```

`task test`, `task lint`, `task format` and `task infra:validate` run the suite, the read-only
checks, the rewriting formatters and the credential-free Terraform check. `task` alone lists them.

`infra/` needs Terraform at the version `infra/main.tf` requires. `requires-python` is held at the
Python that Glue runs, because a job built for a higher floor cannot run there.

`lakeworks` resolves from GitHub at a tag, never a branch. `pyproject.toml` says why, above the
dependency.

## Starting from scratch

```bash
terraform -chdir=infra init -backend=false   # providers and the naming module; touches no state
terraform -chdir=infra validate              # fails if pipeline.yml lacks a key the module reads

# Everything below reaches AWS, as whatever credentials the shell holds.
ENV=dev                                      # the one place the environment is typed; dev or prod
terraform -chdir=infra init \
  -backend-config="bucket=lakeworks-tfstate-<management-account-id>" \
  -backend-config="key=$ENV/animal/conform/terraform.tfstate"
terraform -chdir=infra apply -var env="$ENV" -var artifact_sha=$(git rev-parse --short HEAD)
terraform -chdir=infra output glue_job_name  # the name Glue holds the job under
```

The first two commands need no credentials. `validate` decodes `pipeline.yml` and fails on any key
the module reads that the spec lacks. It does not run the precondition that refuses a job whose
`type` is not `glue_spark`. `apply` runs it.

The backend is partial. `infra/backend.tf` leaves out the bucket and the key, because a backend
block cannot read a variable and both vary. The bucket's name carries an account id, and the key
carries the environment, so both are passed at init. The key's env segment and `-var env` both read
`ENV`, so one environment's resources are never recorded in the other's state. A `prod` deploy sets
`ENV=prod` and runs the same commands.

The provider assumes no role. The job lands in the account the shell's credentials resolve to, and
the bucket names the naming module builds carry that account's id. The buckets and databases the
job uses are `lakeworks-platform-core`'s, so that repo is applied first.

`apply` creates the role, its policy, the log group and the Glue job. It uploads nothing. Glue reads
the script from `s3://<ops bucket>/artifacts/animal-conform/<artifact_sha>/jobs/conform.py`.
`--extra-files` stages `<artifact_sha>/sources/` and `<artifact_sha>/pipeline.yml` from the same
prefix. The job reads the source specs from `sources/` in its working directory. It reads its audit
from `pipeline.yml` beside them. The source specs are the YAML files of `lakeworks-animal-sources`.
`pipeline.yml` is this repo's, at the same commit as the script. All three have to be at those
paths before the first run. When `pipeline.yml` was never staged, the run raises
`FileNotFoundError` before it reads a table. A run whose
`sources/` was never staged raises `FileNotFoundError` rather than conforming zero sources. A run
that conforms nothing and reports success looks exactly like a working one.

## `jobs/conform.py` — every source through one path, with no branch that names a source

Sources disagree three ways, and the job reconciles each without a per-source branch.

| Conflict | Example |
| --- | --- |
| Shape | Austin publishes separate intake and outcome feeds; Sonoma publishes one row carrying both |
| Grain | One row per animal in some feeds, one row per animal-visit in others |
| Vocabulary | `Return to Owner` / `RETURN TO OWNER` / `RTO` are the same outcome |

**The load-bearing claim: `jobs/conform.py` contains no source-specific branch.** Each difference is
data. Shape and column mapping are declared per source in `lakeworks-animal-sources`. Vocabulary is
a row in `dim_outcome_type`. A source that does not fit gets a declaration or a dimension row, never
an `if` naming it. Thirty sources handled by thirty `if` statements is thirty near-identical code
paths that diverge over two years, each with its own retry bug.

The one piece of genuine code is the shape dispatch. It is an enum with a branch per member and no
catch-all. A source declaring a shape with no branch fails the run with a `ValueError`. It never
falls through to whichever shape was written first.

`VOCABULARIES` in `jobs/conform.py` declares each vocabulary once: its table, the raw column and the
canonical column. Outcome type and breed are the two today. A spelling with no row in its vocabulary
table becomes `__unmapped__`, never null. A null is indistinguishable from a value the source never
gave. For each vocabulary that a run leaves with any spelling unmapped, the run logs a warning. The
warning lists each source's unmapped spelling with its event count. The fix for each spelling is a
row in that vocabulary's table with that `source_id` and `raw_value`.

Every run conforms all of bronze, so its write replaces the table's rows rather than appending to
them. The write goes through write-audit-publish. The events land on an Iceberg branch. The job
publishes the branch only if every declared assertion holds. `pipeline.yml` declares them under
`orchestration.audit.assertions`, and today it declares two. The first requires one row per animal
key, event time and event type. The second requires that rows arrived. Each entry names the
`lakeworks.iceberg` function that builds it, and the job refuses a name that the library does not
build. The job also deduplicates events on the grain that the `grain_is_unique` entry names, so the
window and the audit cannot disagree. A failed audit leaves the branch in place for inspection and
the published table untouched.

## `pipeline.yml` — the spec Terraform reads rather than restates

`infra/main.tf` reads `pipeline.yml` with `yamldecode`. A second declaration of the same facts in
HCL is a second thing to keep in sync. It is the one that drifts, because nothing runs the HCL copy
against real data.

Terraform reads the pipeline's name, domain and owner, its first job, and its `reads` and `writes`.
From the job it takes the entrypoint, the Glue version, the worker type, the worker count per
environment, the timeout and the concurrency limit, and it checks the job's `type`. Each of the
job's `arguments` reaches Glue as `--NAME`, and `iceberg` decides whether Glue loads the Iceberg
runtime. The warehouse and the staged files are derived here and cannot be redirected from the
spec. Each table name carries an `{env}` placeholder that `-var env` fills, so one spec drives both
environments.

`jobs/conform.py` reads one part of the spec, `orchestration.audit.assertions`, from the copy staged
with it. Nothing in this repo reads the `schedule`, `maintenance` or `alerts` blocks, or
`orchestration`'s `pattern` and `on_fail`.

**The Glue catalog and S3 permissions are both generated from the declared `reads` and `writes`.**
The job can read only the tables it declares reading. It can create or update only the tables it
declares writing. Adding a table to the spec grants access to its database and its data with no
other edit.

Each table's S3 grant covers its database's location followed by the table's name. Iceberg places a
table created with no `LOCATION` there. `lakeworks-platform-core` locates each database at the
naming module's warehouse prefix for its layer and domain. So the job reads `shelter_feed` under
`warehouse/bronze/animal/shelter_feed/`. The role reads its read and write tables, writes only its
write tables, and lists keys only under those prefixes. When a table's creator gives it an explicit
`LOCATION` elsewhere, its data sits outside the grant. The job then fails on that table with
`AccessDenied`.

Hand-writing a policy statement to unblock something breaks that property silently. The job then
holds access the spec does not account for, and nothing reports it.

## `infra/` — the Terraform lives beside the code it deploys

One PR changes the job and its infrastructure together. Its deploy is two steps: upload that
commit's artifact to the ops bucket, then apply with the same `artifact_sha`. The arrangement
fits because this pipeline owns its Glue job, its role and its state exclusively. The lakeworks
design calls it Type A.

The design puts the `sensor` domain the other way, with its Terraform in a repo of its own. There,
one stream is designed to feed two jobs. Beside the code, that stream would have no owner: in either
consumer's repo it makes the other depend on a peer, and in both it is defined twice. The
comparison between the two arrangements is itself a deliverable. This repo is not converged toward
the other one for the sake of consistency.

| | Terraform beside the code | Terraform in its own repo |
| --- | --- | --- |
| A code and infrastructure change | One PR, deployed as an artifact upload then an apply naming the same sha | Two PRs, and the order matters |
| A module version bump across pipelines | One PR per pipeline | One PR |
| A resource two pipelines share | Has no owner | The infra repo owns it |
| Blast radius of an apply | One pipeline | Every pipeline in the repo |

`artifact_sha` must be a hex commit sha, and a branch or tag fails validation. The S3 path is the
only versioning Glue offers. A job whose script is `latest.py` cannot be rolled back and cannot be
reproduced. An apply with an earlier sha points the job back at that sha's script.

Nothing here reads another repo's Terraform state. The bucket, role, log group and job names come
from the naming module, built from the environment, the domain, the pipeline and the account id.
A `terraform_remote_state` data source would hand this repo the whole platform state file in
exchange for a single value.
