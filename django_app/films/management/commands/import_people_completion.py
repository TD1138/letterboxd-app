import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from films.models import Film, PeopleImportReport, PersonCompletion, PersonFilmSnapshot


class Command(BaseCommand):
    help = 'Import legacy actor and director completion summaries and matching film rows.'

    def add_arguments(self, parser):
        parser.add_argument('--source', default=settings.LEGACY_DB_PATH)

    def handle(self, *args, **options):
        source = Path(options['source']).resolve()
        if not source.is_file():
            raise CommandError(f'Source database does not exist: {source}')
        data, details = {}, {}
        try:
            with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                conn.execute('BEGIN')
                for role in ('actor', 'director'):
                    summary_table = f'precomputed_{role}_completion'
                    film_table = f'precomputed_{role}_film_level'
                    summary = [dict(r) for r in conn.execute(f'SELECT * FROM {summary_table}')]
                    rows = [dict(r) for r in conn.execute(f'SELECT f.* FROM {film_table} f INNER JOIN {summary_table} s ON s.PERSON_ID = f.PERSON_ID')]
                    total = conn.execute(f'SELECT COUNT(*) FROM {film_table}').fetchone()[0]
                    data[role] = (summary, rows)
                    details[role] = {'summaries': len(summary), 'source_film_rows': total, 'imported_film_rows': len(rows), 'outside_summary': total - len(rows)}
        except sqlite3.Error as exc:
            raise CommandError(f'Could not read people snapshots: {exc}') from exc
        for role, (summary, rows) in data.items():
            ids = [r['PERSON_ID'] for r in summary]
            if not summary or any(not isinstance(i, int) or i < 0 for i in ids) or len(ids) != len(set(ids)):
                raise CommandError(f'Invalid, duplicate or empty {role} summaries; no people data was changed.')
            pairs = Counter((r['PERSON_ID'], r['FILM_ID']) for r in rows)
            details[role]['duplicate_person_film_pairs'] = sum(1 for count in pairs.values() if count > 1)
        film_ids = dict(Film.objects.filter(active=True).values_list('legacy_id', 'id'))
        missing = {r['FILM_ID'] for _, rows in data.values() for r in rows if r['FILM_ID'] not in film_ids}
        if missing:
            raise CommandError(f'{len(missing)} film IDs in people snapshots are absent from the active catalogue; no people data was changed.')
        portrait_root = Path(settings.PORTRAIT_ROOT)
        portraits = {p.name for p in portrait_root.glob('*.jpg')}
        try:
            with transaction.atomic():
                PersonCompletion.objects.all().delete()
                summaries = []
                for role, (rows, _) in data.items():
                    for r in rows:
                        summaries.append(PersonCompletion(role=role, source_person_id=r['PERSON_ID'], name=r[role.upper() + '_NAME'] or '',
                            total_films=r['TOTAL_FILMS'], films_watched=r['FILMS_WATCHED'], percent_watched=r['PERCENT_WATCHED'],
                            films_rated=r['FILMS_RATED'], percent_rated=r['PERCENT_RATED'], personal_rating_mean=r['MY_RATING_MEAN'],
                            letterboxd_rating_mean=r['LETTERBOXD_RATING_MEAN'], letterboxd_watch_count=r['LETTERBOXD_WATCH_COUNT'],
                            letterboxd_watches_per_film=r['LETTERBOXD_WATCHES_PER_FILM'], top_five_rating=r.get('TOP_FIVE_RATING'),
                            has_portrait=f"{r['PERSON_ID']}.jpg" in portraits))
                PersonCompletion.objects.bulk_create(summaries, batch_size=500)
                people = {(r.role, r.source_person_id): r.id for r in PersonCompletion.objects.all()}
                batch = []
                for role, (_, rows) in data.items():
                    for r in rows:
                        batch.append(PersonFilmSnapshot(person_id=people[(role, r['PERSON_ID'])], film_id=film_ids[r['FILM_ID']],
                            watched=None if r['WATCHED'] is None else bool(r['WATCHED']), rated=None if r['RATED'] is None else bool(r['RATED']),
                            letterboxd_rating=r['FILM_RATING'], personal_rating_scaled=r['FILM_RATING_SCALED'], algo_score=r['ALGO_SCORE'], film_position=r['FILM_POSITION']))
                        if len(batch) == 1000:
                            PersonFilmSnapshot.objects.bulk_create(batch, batch_size=1000)
                            batch = []
                if batch:
                    PersonFilmSnapshot.objects.bulk_create(batch, batch_size=1000)
                PeopleImportReport.objects.create(source=str(source), details=details)
        except (KeyError, TypeError, ValueError) as exc:
            raise CommandError(f'Invalid people snapshot: {exc}; no people data was changed.') from exc
        for role, values in details.items():
            self.stdout.write(f"{role}: {values['summaries']} people, {values['imported_film_rows']} film rows, {values['outside_summary']} rows outside the completion list, {values['duplicate_person_film_pairs']} repeated person-film pairs.")
