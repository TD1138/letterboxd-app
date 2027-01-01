# Django migration

The Django app is an early, read-only watchlist slice, not a replacement for the existing Streamlit apps or daily pipeline. Letterboxd exports remain the source of truth. The import reads the existing SQLite precomputed snapshot; it does not import the full database or update Letterboxd.

## Run locally

With Docker Desktop running, from the repository root:

```sh
docker compose up --build -d
docker compose exec web python manage.py migrate
docker compose exec web python manage.py import_film_snapshot
docker compose exec web python manage.py import_personal_data
docker compose exec web python manage.py import_year_completion
docker compose exec web python manage.py import_people_completion
docker compose exec web python manage.py import_model_explanations
```

Visit http://localhost:8765. The database and posters under `db/` are mounted read-only. The command reads `db/lb-film-local.db` by default; use `--source /legacy/your-file.db` to choose another file in that directory. Use a consistent database snapshot and avoid running the legacy update at the same time. Re-running the import updates the film catalogue and atomically replaces the presentation snapshot, retaining existing internal film IDs. Films absent from a later import are marked inactive, not deleted. PostgreSQL data lives in the Compose volume.

The source snapshot can be stale; it is refreshed by the existing pipeline. The second import copies diary entries, diary identifiers, personal rankings, ratings and local overrides into separate read-only Django tables. Re-importing replaces these copies; it does not change the source or submit changes to Letterboxd. Diary identifiers remain separate because the source does not explicitly associate them with individual rewatches. Detailed enrichment and the update pipeline remain in the legacy system.
The year import copies the existing precomputed year statistics. Year summaries and film lists come from separate legacy snapshots and may not have identical totals.
Diary charts reproduce the legacy Explorer's 7- and 28-day daily rolling averages. Days with no rated narrative feature contribute zero to the rating series, so that series is not the average rating of watched films; review this definition before treating it as a ratings trend.
The people import copies actor and director completion summaries and their matching film rows. It retains repeated rows and reports credits outside those completion lists on the audit page; it is not yet a full cast and crew import. Run the film snapshot import first, since people film rows reference its film catalogue.
The Explorer's collection, availability, genre, release, rating and runtime filters use the film snapshot. After upgrading to a version with new snapshot fields, rerun `import_film_snapshot` to populate them. Streaming choices reflect the legacy source and may be out of date until its next refresh.
The model-explanation import copies the stored SHAP contributions and the model's predicted difference from Letterboxd; it does not train a model or import the feature values. Run it after the film snapshot import and refresh it after the legacy model is rerun.
The dedicated Rank a film page shows unrated diary films as poster cards and can save or remove Django-local position proposals. The ranking list and neighbouring comparison also use poster cards. Proposals are separate from the imported legacy overrides and Letterboxd rankings; imports do not overwrite them, and no scaled rating is calculated or sent to Letterboxd. The neighbouring comparison uses the imported ranking, without applying local proposals; year, genre and director groups draw on the imported film and people snapshots and may be incomplete.
The audit page reports source ID duplicates, invalid IDs, counts, poster coverage and watchlist IDs absent from the precomputed snapshot. The legacy snapshot selects content marked as `movie`; entries marked `tv` or with unknown content type are excluded from the current watchlist but remain in the catalogue. Unknown types need review rather than automatic classification. The audit reflects the last import, not later changes in the source.

## Next steps

- Map and validate the complete source schema, identities, and authoritative database before migrating persistent data.
- Import remaining enrichment and recommendation outputs, preserving provenance.
- TODO: Extend the daily update's error correction to investigate and refresh missing or incorrect content types and metadata for watchlist films absent from the precomputed snapshot; review the 460 unknown and 118 TV classifications before changing them.
- TODO: Investigate the current JustWatch integration and API failure before restoring streaming refreshes. `TEMP_OVERRIDE=True` in `watchlist_toolkit/data_prep/justwatch_utils.py` currently disables updates; check the library/API, matching and provider configuration, and avoid overwriting existing availability on failed lookups.
- TODO: Audit the prediction system as a whole against current 2027 modelling options and the app's goals. Review its target, evaluation and suitability, then inspect feature choices, coverage, freshness, data quality and leakage before deciding whether to retain, improve or replace it.
- TODO: Review whether diary rating trends should average only rated watches instead of the legacy zero-filled daily average.
- Recreate the Explorer and Every Film Ranked workflows, then migrate and test the refresh pipeline.
- Compare counts, filters, rankings and scores against a fixed source snapshot before switching over.
- TODO: Review whether Letterboxd exports should remain authoritative for personal rankings and other user-maintained data.
- At the end of each completed migration phase, include a suggested commit message in the progress report.
