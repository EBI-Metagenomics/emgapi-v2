# proteins: the MGnify proteins app

Gives an MGYP accession to every protein of the assemblies, and keeps all proteins, contigs and occurrences for protein releases.

Proteins belong to an assembly analysis. The unit is an **assembly proteins** record: the proteins of one assembly (ERZ), for one assembly analysis (MGYA), predicted by one version (`major.minor`) of the source pipeline. Every record has an MGYA. Study, biome and privacy flags come through the MGYA.

The source is the pipeline that called the genes. Today it is always `assembly_analysis`: ASA calls the genes, and protein ingestion reads the outputs of annotated analyses, new ones when their batch ends, old ones by hand. `gene_calling` is reserved for gene calling before ASA, which is not built yet. Each source has its own version numbers, so the source is part of the record's key.

## Parts

| Part | What it is |
|---|---|
| MGYP database | PostgreSQL, Django alias `mgyp`, schema `proteindb`. It holds the hash and id of each protein, the assembly proteins records, the gene callers, the staged rows and the dataset updates. `sql/mgyp_schema.sql` creates it, not Django migrations. The models in `models.py` are unmanaged. |
| Protein dataset | A DuckLake in `EMG_CONFIG.proteins.dataset_dir`: its catalogue, `catalog.ducklake`, its Parquet files under `data/`, and the catalogue's backups under `backups/`. All proteins, contigs and occurrences, with one publication for each dataset update, which holds that day's metadata snapshot. Beside them, `v1/analyses.parquet` is MGnify v1's copy of the legacy analyses. Protein releases read it. |
| Accessioning core | `accessioning/`: the hash contract, reading the predicted genes, the MGYP lookup and the staging transaction. It uses the models; the raw SQL is in `ProteinQuerySet.allocate()` and `StagedQuerySet.copy_rows()`. |

| Path | |
|---|---|
| `sql/mgyp_schema.sql`, `sql/mgyp_roles.sql` | The schema and its grants, and the role settings |
| `apps.py`, `models.py`, `admin.py`, `routers.py` | Django: the system check, unmanaged models, read-only admin, the router |
| `accessioning/` | The accessioning core |
| `readers.py` | The FASTA and GFF readers |
| `ingestion/assembly_analyses.py` | Pending analyses, chunks, and the ingestion of one analysis |
| `dataset/lake.py`, `dataset/parquet_files.py`, `dataset/export/metadata_snapshot.py` | The lake, the schemas of its tables, and the metadata snapshot |
| `dataset/export/daily_update.py` | The steps of the dataset update |
| `status.py` | The state and its checks |
| `dataset/build.py`, `management/commands/build_mgyp_database.py` | Building the MGYP database from the protein dataset, after the migration and to recover a lost database. A command, because it runs as `proteindb_owner` |
| `workflows/flows/protein_ingestion/` | The Prefect flows, which run the rest of the work |

## Settings and roles

| Setting | |
|---|---|
| `MGYP_DATABASE_URL` | The `mgyp` alias, as `proteindb_accession`. Without it, the alias does not exist, and `manage.py check` shows warning `proteins.W001`. |
| `EMG_PROTEINS__DATASET_DIR` | The protein dataset. The jobs of the `slurm` work pool must be able to create and delete files in it. |
| `EMG_PROTEINS__TMP_DIR` | The dataset update's scratch, and where DuckDB spills while it sorts the rows it publishes, on `/hps/nobackup`. It must exist, and the jobs of the `slurm` work pool must be able to create and delete files in it. |
| `EMG_PROTEINS__DUCKDB_MEMORY_LIMIT` | The memory limit of DuckDB when it sorts, `32GB`. DuckDB goes over it, so keep it about half of the job memory. |
| `EMG_PROTEINS__INGESTION_CHUNK_SIZE` | Analyses in one chunk flow run, `50`. |
| `PREFECT_LOGGING_EXTRA_LOGGERS` | `proteins`, Prefect's own setting: the proteins app's log lines then go to the flow runs too, not only to the console. |

The Prefect variable `protein_ingestion_enabled` switches the protein ingestion on. It is off unless its value is `true`, the JSON value, and off when the variable does not exist: `run_assembly_batch` then starts no listing, and the listing does nothing, even when run by hand. Both read it when they check, so a batch that is already running sees a change. `ingest_analysis_proteins` ignores it. Set it in the Prefect UI's Variables page. `prefect variable set` reads the variable by name first, so while it does not exist the command waits on the client's retries of a 404: run it with `PREFECT_CLIENT_RETRY_EXTRA_CODES=0`.

| Role | Used by |
|---|---|
| `proteindb_owner` | `mgyp_schema.sql`, `build_mgyp_database` |
| `proteindb_accession` | emgapi-v2's `mgyp` alias: protein ingestion, dataset update, admin |
| `proteindb_read` | People, for queries by hand |
| `proteindb_load` | Unused. It has only `USAGE` on the schema |

## Setting up an environment

1. As `proteindb_owner`: `psql "<owner URI>" -v ON_ERROR_STOP=1 --single-transaction -f proteins/sql/mgyp_schema.sql`.
2. As a role that can alter the roles: `mgyp_roles.sql`, in the same way. Until it is applied, add `?options=-c%20search_path%3Dproteindb` to the database URL.
3. In production, once the migration has written the protein dataset's first publication, as `proteindb_owner`: `python manage.py build_mgyp_database --dsn "host=H dbname=D user=proteindb_owner options='-c search_path=proteindb'"`. The DSN names the schema, since `proteindb_owner` has no `search_path` of its own. It fills the MGYP database from the protein dataset, and refuses a schema that is not empty, so an interrupted build starts again from step 1, after `DROP SCHEMA proteindb CASCADE`. It writes about 1 TB of WAL in a few hours, which can fill the WAL archive and stop the server, so WAL archiving is off while it runs, and on again with a base backup before the protein ingestion is switched on. For the migrated protein dataset it takes about 6 h, with a peak of about 2 GB, so it runs as a SLURM job, with `--time=16:00:00 --mem=8G --cpus-per-task=8`. Its log starts with the warning `proteins.W001`, which is expected: it connects through `--dsn`, not the `mgyp` alias. A venv outside emgapi-v2's images needs `psycopg[binary]` too, which brings its own libpq.
4. Set the settings above in the `env` of the base job template of the `slurm` work pool, and register the deployments. The jobs need a `HOME` too: DuckDB keeps the DuckLake extension in `~/.duckdb/extensions/<DuckDB version>/`, and downloads it there on first use. So the first dataset update after an upgrade of DuckDB downloads it again. Where the nodes cannot download it, install it once as the jobs' user: `python -c "import duckdb; duckdb.sql('INSTALL ducklake')"`.

## Flows

| Deployment | Start | Does |
|---|---|---|
| `ingest_assembly_proteins_deployment` | `run_assembly_batch`, once it has synced the batch's results, or by hand. Only while the Prefect variable `protein_ingestion_enabled` is `true` | Lists the pending analyses (state `ANALYSIS_ANNOTATIONS_IMPORTED`, a pipeline version with gene-caller rules, no assembly proteins record yet, the lowest id of each ERZ and version), and starts one chunk flow for each chunk of one study. Does not wait. |
| `ingest_assembly_proteins_chunk_deployment` | Started by the flow above | Ingests each analysis of the chunk. A failed analysis does not stop the others. |
| `ingest_analysis_proteins_deployment` | By hand | Ingests one MGYA, or every annotated analysis of one ERZ, of a pipeline version with gene-caller rules. |
| `update_protein_dataset_deployment` | 02:00 UTC | Publishes the staged rows in the protein dataset, reads the publication back, syncs its files, and backs up the catalogue to `backups/`, keeping the last 7, before it deletes the rows from staging. Holds the lake from start to end: a run that finds it held changes nothing and ends as `Skipped`. A run that fails is retried once, 30 minutes later. |
| `check_proteins_status_deployment` | 08:00 UTC | Logs the state, and fails if any check fails. |

Each chunk run is named after its first MGYA. Each analysis logs its steps: the files read, the lookup, each chunk of up to 100,000 new proteins as it starts, the staging, and the result, or that it was skipped. These lines and the dataset update's warnings come from the proteins app, so they reach the flow runs only with `PREFECT_LOGGING_EXTRA_LOGGERS` set. They always go to the console, that is the SLURM job's output, `slurm-<job id>.out` in the work pool's working directory.

The schedules are inactive until cutover, and the protein ingestion is off until the Prefect variable `protein_ingestion_enabled` is set to `true`, after the migration.

`check_proteins_status` logs the state, with every dataset update started in the last day, and each failed check. Run the deployment by hand to see the state now. The checks fail when:

- the last dataset update finished more than 36 h ago, or there has been none;
- a staged row is more than 48 h old;
- protein ids are above 90 % of 10¹²;
- annotated assembly analyses have a pipeline version with no gene-caller rule, other than the legacy versions 1.0 to 5.0: the migration gives 4.1 and 5.0 their records, and the older versions have none. The listing skips them;
- an assembly proteins record has an MGYA that is in neither emgapi-v2 nor MGnify v1, so releases publish none of its proteins;
- no MGYA's metadata is from MGnify v1 any more, and the protein dataset still has its copy of v1, `v1/analyses.parquet`.

**A release** does not pause the update. The release pipeline's dump opens the lake read-only, so the two take turns: an update that starts while the dump reads ends as `Skipped`, and the next update takes everything staged.

## Failures

| Failure | Do |
|---|---|
| An analysis fails in a chunk | Read its error in the chunk flow run. Fix the cause, then run `ingest_analysis_proteins` for that MGYA, or `ingest_assembly_proteins` again. |
| `InvalidInput` | Investigate the gene caller output of that analysis. Nothing was written. |
| `IncompleteRerun` | Find out why a second run of the same ERZ and `major.minor` predicted proteins that the first did not. Nothing was written. |
| `AnalysisAlreadyRecorded` | The MGYA already has a record of another ERZ or `major.minor`, named in the error. Find out which is right, that record or the analysis in emgapi-v2. Nothing was written. |
| `UnsupportedPipelineVersion`, `NotImplementedError`, or the check reports a pipeline version with no gene-caller rule | The pipeline version of the analysis has no rule yet. Add it to `GeneCaller.BY_PIPELINE_VERSION` and `Analysis.predicted_genes_files()`. |
| A dataset update failed | The flow run retries it once, 30 minutes later, and the next day's run takes over if the retry fails too. To publish sooner, run it again. An update that failed before it published leaves its rows staged for the next one. If it published, the next one's first step finishes it, reading its publication back before it deletes the staged rows, so they are never published twice. |
| The check reports that the last dataset update finished more than 36 h ago, and the update's runs ended as `Skipped`, with "Another process has … open" | Another process has the lake's catalogue open. If it is an update, `build_mgyp_database` or a release's dump that still runs, let it finish, or cancel its SLURM job if it is stalled. Otherwise it is a query by hand: ask the team to quit every DuckDB session, notebook or job that has the lake open, on the login nodes too, where no time limit ends one. Once everyone has, run `update_protein_dataset_deployment` by hand. A read-only attach would succeed beside other readers, so only the update shows whether the lake is free. If it ends as `Skipped` again, ask the cluster team to end the processes that hold a lock on `catalog.ducklake`. |
| A dataset update fails with "could not be read back" or "does not match its record" | A publication that did not finish has lost files or holds other rows than were staged, as when DuckLake deletes the files of a commit that reported an error. Its rows are still staged, and every update stops there. Restore the catalogue, as below, from the newest backup whose name lacks the publication's UUID, which the error gives. The next update publishes the rows again. |
| The lake's catalogue is lost or damaged, or must be restored | Pause the schedule of `update_protein_dataset_deployment`, and check that nothing has the lake open. Remove `catalog.ducklake` and `catalog.ducklake.wal`, since DuckDB refuses a catalogue with another's WAL beside it, and copy a backup from `backups/` to `catalog.ducklake`: the newest, which holds every done update, unless a row above says otherwise. Resume the schedule. |
| A dataset update fails with "The protein dataset lacks the done updates of" | The lake was restored to before those publications, whose staged rows are deleted, so no update can publish them again. Stop the update's schedule. If only the catalogue was restored, restore it again from the newest file in `backups/`, as above, which holds every done update. If the whole protein dataset was restored, its later files and backups are lost too, and must come back from a later backup of the file system. |
| The dataset update logs "withholding the records of N MGYAs", and the check reports MGYAs in neither emgapi-v2 nor MGnify v1 | Those MGYAs of the MGYP database are in neither emgapi-v2 nor MGnify v1, so releases publish none of their proteins. Find out why the analyses were deleted, and restore them: the next update puts them back. |
| The check reports that no MGYA's metadata is from MGnify v1 | The import of the legacy studies into emgapi-v2 is complete. Delete `v1/analyses.parquet` from the protein dataset. |
| A file of the protein dataset is lost or corrupted | Restore it from the file system's backups. Files are never changed after they are written. |
| The MGYP database lost commits that the dataset update has not read | No publication has those MGYPs, but someone could have seen them, so they must never be given again. Set the Prefect variable `protein_ingestion_enabled` to `false`, and wait until no ingestion run is pending or running. As `proteindb_owner`, skip 10⁸ ids: `SELECT setval('proteindb.protein_id_seq', last_value + 100000000) FROM proteindb.protein_id_seq`. Set it to `true` again and run `ingest_assembly_proteins` once: it finds the records that were lost. |
| The MGYP database is lost | Restore it from the PostgreSQL backups. Unless the restore is known to have lost no commits, continue as for lost commits, above. |
| A dataset update fails with "The protein dataset is ahead of the MGYP database" | The restored database is older than the last done dataset update, so it lost MGYPs that the protein dataset already has. Stop the protein ingestion, because it could give new MGYPs to those proteins. Restore to a later point if you can. If you cannot, rebuild it from the protein dataset, as below. |
| The MGYP database is lost, and cannot be restored | Rebuild it from the protein dataset. Set the Prefect variable `protein_ingestion_enabled` to `false`, and wait until no ingestion run is pending or running. As `proteindb_owner`, drop the schema (`DROP SCHEMA proteindb CASCADE`), apply `mgyp_schema.sql` again, ask the DB team to turn WAL archiving off, and run `python manage.py build_mgyp_database --dsn "host=H dbname=D user=proteindb_owner options='-c search_path=proteindb'" --rebuild` as a SLURM job, as in step 3 of [Setting up an environment](#setting-up-an-environment). The lost database could have given MGYPs that no publication carries, so protein ids start at the protein dataset's highest plus 10⁸. If a restored database's `protein_id_seq` is higher, or the loss is known to be smaller, give the first id with `--protein-id-start N`. The command refuses an N at or below the protein dataset's highest id. Once it has finished, ask the DB team to turn archiving on again and take a base backup. Set it to `true` again and run `ingest_assembly_proteins_deployment` once: the analyses whose records were lost are pending again, and get new MGYPs. |

### Only one writer

DuckDB locks the lake's catalogue, `catalog.ducklake`, for as long as a process has it open: one process to write, or any number to read. The dataset update holds it from its first step to its last, and `build_mgyp_database` holds it to read, as does every query by hand. An update that finds it held writes nothing, to the MGYP database or the lake, and ends in the Prefect state `Skipped`, which is not retried. The lock ends with the process that holds it, so there is no record to clear by hand. If updates keep being skipped, the check of the last update fails: see the skipped updates in [Failures](#failures).

## Tests

`pytest proteins`. The tests run against an `mgyp` test database with `mgyp_schema.sql` and `mgyp_roles.sql` applied, as the runtime roles, so the grants are tested too. They cover:

- the hash contract, and the FASTA and GFF readers;
- the schema, the roles' privileges, the router and the `proteins.W001` warning;
- accessioning: new and known proteins, reruns, an MGYA already recorded under another version, a kill before and after the commit, concurrent analyses meeting the same new proteins, and lookups that read one partition per query;
- the listing of pending analyses, the chunks, and ingestion by hand;
- every step of the dataset update, a crash at each step, a failure retried before and after the commit, a publication whose files were deleted after its commit, which stops updates until the catalogue is restored from its backup, an analysis committed while an update reads, a record withheld from the snapshot, an update that finds the lake held, and a lake that lacks a done update or holds a publication that `dataset_update` lacks, even once a restore has given that publication's update id to another;
- an assembly's records sharing its contigs and occurrences, on the same day and on later days, and a migrated assembly that holds a contig twice;
- the lake: its tables, its lock, the publication's checksums, its read-back, the sync of its files, the catalogue's backups, and the metadata snapshot;
- every status check, and the report of the last day's dataset updates;
- the MGYP database build, a rebuild after the database is lost, and a build refused by the read-back.
