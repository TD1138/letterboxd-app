import sqlite3
from contextlib import closing
from pathlib import Path
from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from films.models import FilmSnapshot


class Command(BaseCommand):
    help = 'Replace the Django film snapshot from a read-only legacy SQLite database.'

    def add_arguments(self, parser):
        parser.add_argument('--source', default=settings.LEGACY_DB_PATH)

    def handle(self, *args, **options):
        source = Path(options['source']).resolve()
        if not source.is_file():
            raise CommandError(f'Source database does not exist: {source}')
        try:
            with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                rows = conn.execute('''SELECT a.FILM_ID, a.FILM_TITLE, a.LETTERBOXD_URL,
                    a.FILM_YEAR, a.FILM_RUNTIME, a.ALL_FILM_GENRES, a.STREAMING_SERVICES,
                    a.ALGO_SCORE, a.FILM_RATING, a.FILM_WATCH_COUNT, a.SEEN,
                    a.PRIORITY_WATCHLIST FROM precomputed_all_films a''').fetchall()
                watchlist_ids = {row[0] for row in conn.execute('SELECT FILM_ID FROM WATCHLIST')}
        except sqlite3.Error as exc:
            raise CommandError(f'Could not read legacy database: {exc}') from exc
        if not rows:
            raise CommandError('Source snapshot is empty; existing data has not been changed.')
        ids = [row['FILM_ID'] for row in rows]
        if any(not film_id or len(film_id) > 100 for film_id in ids) or len(ids) != len(set(ids)):
            raise CommandError('Source has missing, oversized or duplicate film IDs; existing data has not been changed.')
        films = [FilmSnapshot(film_id=r['FILM_ID'], title=r['FILM_TITLE'] or '',
                 letterboxd_url=r['LETTERBOXD_URL'] or '', year=r['FILM_YEAR'], runtime=r['FILM_RUNTIME'],
                 genre=r['ALL_FILM_GENRES'] or '', streaming=r['STREAMING_SERVICES'] or '',
                 algo_score=r['ALGO_SCORE'], letterboxd_rating=r['FILM_RATING'], watch_count=r['FILM_WATCH_COUNT'],
                 seen=bool(r['SEEN']), priority=bool(r['PRIORITY_WATCHLIST']), on_watchlist=r['FILM_ID'] in watchlist_ids) for r in rows]
        with transaction.atomic():
            FilmSnapshot.objects.all().delete()
            FilmSnapshot.objects.bulk_create(films, batch_size=500)
        self.stdout.write(self.style.SUCCESS(f'Imported {len(films)} films; {sum(f.on_watchlist for f in films)} on the watchlist.'))
        missing = watchlist_ids - set(ids)
        if missing:
            self.stderr.write(self.style.WARNING(f'{len(missing)} watchlist film IDs are absent from the legacy precomputed snapshot and are not shown.'))
