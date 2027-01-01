import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from films.models import YearCompletion


class Command(BaseCommand):
    help = 'Import the legacy precomputed year completion snapshot.'

    def add_arguments(self, parser):
        parser.add_argument('--source', default=settings.LEGACY_DB_PATH)

    def handle(self, *args, **options):
        source = Path(options['source']).resolve()
        if not source.is_file():
            raise CommandError(f'Source database does not exist: {source}')
        try:
            with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                rows = [dict(row) for row in conn.execute('SELECT * FROM precomputed_year_completion')]
        except sqlite3.Error as exc:
            raise CommandError(f'Could not read year completion snapshot: {exc}') from exc
        years = [row['FILM_YEAR'] for row in rows]
        if not rows or any(not isinstance(year, int) for year in years) or any(count > 1 for count in Counter(years).values()):
            raise CommandError('Year snapshot is empty or has invalid or duplicate years; no data was changed.')
        try:
            records = [YearCompletion(year=r['FILM_YEAR'], total_films=r['TOTAL_FILMS'], films_watched=r['FILMS_WATCHED'],
                percent_watched=r['PERCENT_WATCHED'], films_rated=r['FILMS_RATED'], percent_rated=r['PERCENT_RATED'],
                percent_watches_rated=r['PERCENT_WATCHES_RATED'], letterboxd_rating_mean=r['LETTERBOXD_RATING_MEAN'],
                personal_rating_mean=r['MY_RATING_MEAN'], letterboxd_watch_count=r['LETTERBOXD_WATCH_COUNT'],
                letterboxd_watches_per_film=r['LETTERBOXD_WATCHES_PER_FILM'],
                letterboxd_watch_count_watched=r['LETTERBOXD_WATCH_COUNT_WATCHED'],
                letterboxd_watch_count_watched_percent=r['LETTERBOXD_WATCH_COUNT_WATCHED_PERCENT']) for r in rows]
        except KeyError as exc:
            raise CommandError(f'Year snapshot missing a column: {exc}; no data was changed.') from exc
        with transaction.atomic():
            YearCompletion.objects.all().delete()
            YearCompletion.objects.bulk_create(records)
        self.stdout.write(self.style.SUCCESS(f'Imported completion statistics for {len(records)} years.'))
