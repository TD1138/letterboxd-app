import sqlite3
from collections import Counter
from contextlib import closing
from datetime import date
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from films.models import DiaryEntry, DiaryIdentifier, Film, PersonalRanking, PersonalRating, RankingOverride


class Command(BaseCommand):
    help = 'Import read-only diary, ranking, rating and override records from legacy SQLite.'

    def add_arguments(self, parser):
        parser.add_argument('--source', default=settings.LEGACY_DB_PATH)

    def handle(self, *args, **options):
        source = Path(options['source']).resolve()
        if not source.is_file():
            raise CommandError(f'Source database does not exist: {source}')
        tables = ('DIARY', 'DIARY_ID_LOOKUP', 'PERSONAL_RANKING', 'PERSONAL_RATING', 'LOCAL_RANKING_OVERRIDES')
        try:
            with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                conn.execute('BEGIN')
                data = {name: [dict(row) for row in conn.execute(f'SELECT rowid AS source_row, * FROM "{name}"')] for name in tables}
        except sqlite3.Error as exc:
            raise CommandError(f'Could not read legacy database: {exc}') from exc
        if not data['DIARY'] or not data['PERSONAL_RANKING']:
            raise CommandError('Diary or ranking is empty; no personal data was changed.')
        for name in ('PERSONAL_RANKING', 'PERSONAL_RATING', 'LOCAL_RANKING_OVERRIDES'):
            counts = Counter(row['FILM_ID'] for row in data[name])
            if any(count > 1 for count in counts.values()):
                raise CommandError(f'{name} contains duplicate film IDs; no personal data was changed.')
        ids = {row['FILM_ID'] for rows in data.values() for row in rows}
        film_ids = dict(Film.objects.filter(active=True, legacy_id__in=ids).values_list('legacy_id', 'id'))
        missing = ids - film_ids.keys()
        if missing:
            raise CommandError(f'{len(missing)} film IDs are not in the active catalogue; run the film snapshot import or investigate. No personal data was changed.')
        try:
            diary = [DiaryEntry(film_id=film_ids[r['FILM_ID']], source_row=r['source_row'],
                watch_date=date.fromisoformat(r['WATCH_DATE']) if r['WATCH_DATE'] else None,
                watch_order_day=r['WATCH_ORDER_DAY'], rating=r['FILM_RATING'], tags=r['TAGS'] or '',
                first_time_watch=None if r['FIRST_TIME_WATCH'] is None else bool(r['FIRST_TIME_WATCH']),
                narrative_feature=None if r['IS_NARRATIVE_FEATURE'] is None else bool(r['IS_NARRATIVE_FEATURE'])) for r in data['DIARY']]
            identifiers = [DiaryIdentifier(film_id=film_ids[r['FILM_ID']], source_row=r['source_row'], legacy_diary_id=r['DIARY_ID'] or '') for r in data['DIARY_ID_LOOKUP']]
            rankings = [PersonalRanking(film_id=film_ids[r['FILM_ID']], position=r['FILM_POSITION']) for r in data['PERSONAL_RANKING']]
            ratings = [PersonalRating(film_id=film_ids[r['FILM_ID']], basic=r['FILM_RATING_BASIC'], scaled=r['FILM_RATING_SCALED'], percent=r['FILM_RATING_PERCENT']) for r in data['PERSONAL_RATING']]
            overrides = [RankingOverride(film_id=film_ids[r['FILM_ID']], proposed_position=r['PROPOSED_POSITION'], proposed_rating_scaled=r['PROPOSED_RATING_SCALED'], source=r['SOURCE'] or '', source_created_at=str(r['CREATED_AT'] or '')) for r in data['LOCAL_RANKING_OVERRIDES']]
        except (KeyError, TypeError, ValueError) as exc:
            raise CommandError(f'Invalid personal data: {exc}; no personal data was changed.') from exc
        with transaction.atomic():
            for model, records in ((DiaryEntry, diary), (DiaryIdentifier, identifiers), (PersonalRanking, rankings), (PersonalRating, ratings), (RankingOverride, overrides)):
                model.objects.all().delete()
                model.objects.bulk_create(records, batch_size=500)
        self.stdout.write(self.style.SUCCESS(f'Imported {len(diary)} diary entries, {len(identifiers)} diary identifiers, {len(rankings)} rankings, {len(ratings)} ratings and {len(overrides)} overrides.'))
