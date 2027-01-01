# Django migration

The Django app is an early, read-only watchlist slice, not a replacement for the existing Streamlit apps or daily pipeline. Letterboxd exports remain the source of truth. The import reads the existing SQLite precomputed snapshot; it does not import the full database or update Letterboxd.

## Run locally

With Docker Desktop running, from the repository root:

```sh
docker compose up --build -d
docker compose exec web python manage.py migrate
docker compose exec web python manage.py import_film_snapshot
```

Visit http://localhost:8765. The database and posters under `db/` are mounted read-only. The command reads `db/lb-film-local.db` by default; use `--source /legacy/your-file.db` to choose another file in that directory. Use a consistent database snapshot and avoid running the legacy update at the same time. Re-running the import atomically replaces only the Django presentation snapshot. PostgreSQL data lives in the Compose volume.

The source snapshot can be stale; it is refreshed by the existing pipeline. The first import covers watchlist presentation fields only. Diary, rankings, overrides, detailed enrichment, model explanations and the update pipeline remain in the legacy system.
The importer reports watchlist IDs absent from the precomputed snapshot; those films are not shown in the Django page yet and need investigation before parity or cutover.

## Next steps

- Map and validate the complete source schema, identities, and authoritative database before migrating persistent data.
- Import diary, rankings, overrides, enrichment and recommendation outputs, preserving manual data and provenance.
- Recreate the Explorer and Every Film Ranked workflows, then migrate and test the refresh pipeline.
- Compare counts, filters, rankings and scores against a fixed source snapshot before switching over.
- TODO: Review whether Letterboxd exports should remain authoritative for personal rankings and other user-maintained data.
