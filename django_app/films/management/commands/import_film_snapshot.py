import re
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from films.models import Film, FilmSnapshot, ImportAudit


def poster_name(legacy_id):
    if not re.fullmatch(r'f_[A-Za-z0-9]+', legacy_id):
        return ''
    return 'f_' + re.sub(r'([A-Z])', r'\1_', legacy_id[2:]).lower() + '.jpg'


class Command(BaseCommand):
    help = 'Import a read-only legacy snapshot, retaining stable internal film IDs.'

    def add_arguments(self, parser):
        parser.add_argument('--source', default=settings.LEGACY_DB_PATH)

    def handle(self, *args, **options):
        source = Path(options['source']).resolve()
        if not source.is_file():
            raise CommandError(f'Source database does not exist: {source}')
        tables = ['FILM_TITLE', 'FILM_YEAR', 'WATCHLIST', 'WATCHED', 'PRIORITY_WATCHLIST', 'CONTENT_TYPE', 'precomputed_all_films']
        try:
            with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                conn.execute('BEGIN')
                data = {table: [dict(row) for row in conn.execute(f'SELECT * FROM "{table}"')] for table in tables}
        except sqlite3.Error as exc:
            raise CommandError(f'Could not read legacy database: {exc}') from exc

        duplicates, invalid = {}, {}
        for table, rows in data.items():
            counts = Counter(row['FILM_ID'] for row in rows)
            duplicates[table] = [{'id': str(key), 'count': count} for key, count in counts.items() if key is not None and count > 1]
            invalid[table] = sum(count for key, count in counts.items() if not isinstance(key, str) or not key or len(key) > 100)
        details = {'duplicates': duplicates, 'invalid_ids': invalid, 'source_counts': {table: len(rows) for table, rows in data.items()}}
        if not data['FILM_TITLE'] or not data['precomputed_all_films'] or any(invalid.values()) or any(duplicates[t] for t in ('FILM_TITLE', 'FILM_YEAR', 'CONTENT_TYPE', 'precomputed_all_films')):
            ImportAudit.objects.create(source=str(source), details=details, successful=False)
            raise CommandError('Source is empty or has invalid or duplicate IDs in film data. Existing films were not changed; see Audit.')

        titles = {r['FILM_ID']: r for r in data['FILM_TITLE']}
        years = {r['FILM_ID']: r for r in data['FILM_YEAR']}
        types = {r['FILM_ID']: r for r in data['CONTENT_TYPE']}
        snapshots = {r['FILM_ID']: r for r in data['precomputed_all_films']}
        watched = {r['FILM_ID'] for r in data['WATCHED']}
        watchlist = {r['FILM_ID'] for r in data['WATCHLIST']}
        priority = {r['FILM_ID'] for r in data['PRIORITY_WATCHLIST']}
        ids = set(titles) | set(years) | set(types) | set(snapshots) | watched | watchlist | priority
        poster_root = Path(settings.POSTER_ROOT)
        existing_files = {p.name for p in poster_root.glob('*.jpg')}
        poster_names = {legacy_id: poster_name(legacy_id) for legacy_id in ids}
        collisions = Counter(name for name in poster_names.values() if name)
        details['poster_collisions'] = [{'name': name, 'ids': sorted(k for k, v in poster_names.items() if v == name)} for name, count in collisions.items() if count > 1]
        if details['poster_collisions']:
            ImportAudit.objects.create(source=str(source), details=details, successful=False)
            raise CommandError('Legacy poster filenames collide; existing films were not changed. See Audit.')

        with transaction.atomic():
            existing = {f.legacy_id: f for f in Film.objects.all()}
            Film.objects.filter(active=True).update(active=False)
            new_films, updated = [], []
            for legacy_id in sorted(ids):
                title, year, content, snap = titles.get(legacy_id, {}), years.get(legacy_id, {}), types.get(legacy_id, {}), snapshots.get(legacy_id, {})
                film = existing.get(legacy_id) or Film(legacy_id=legacy_id)
                film.title = title.get('FILM_TITLE') or snap.get('FILM_TITLE') or ''
                film.letterboxd_url = title.get('LETTERBOXD_URL') or snap.get('LETTERBOXD_URL') or ''
                film.year = year.get('FILM_YEAR') if year.get('FILM_YEAR') is not None else snap.get('FILM_YEAR')
                film.content_type = content.get('CONTENT_TYPE') or ''
                film.watched, film.on_watchlist, film.priority = legacy_id in watched, legacy_id in watchlist, legacy_id in priority
                film.in_snapshot, film.active = legacy_id in snapshots, True
                name = poster_names[legacy_id]
                film.poster_path = name if name in existing_files else ''
                (updated if film.pk else new_films).append(film)
            Film.objects.bulk_create(new_films, batch_size=500)
            Film.objects.bulk_update(updated, ['title', 'letterboxd_url', 'year', 'content_type', 'watched', 'on_watchlist', 'priority', 'in_snapshot', 'active', 'poster_path'], batch_size=500)
            film_ids = dict(Film.objects.filter(active=True).values_list('legacy_id', 'id'))
            FilmSnapshot.objects.all().delete()
            FilmSnapshot.objects.bulk_create([FilmSnapshot(film_id=k, canonical_film_id=film_ids[k], title=r['FILM_TITLE'] or '',
                letterboxd_url=r['LETTERBOXD_URL'] or '', year=r['FILM_YEAR'], runtime=r['FILM_RUNTIME'],
                genre=r['ALL_FILM_GENRES'] or '', streaming=r['STREAMING_SERVICES'] or '', algo_score=r['ALGO_SCORE'],
                letterboxd_rating=r['FILM_RATING'], watch_count=r['FILM_WATCH_COUNT'], seen=bool(r['SEEN']),
                rated=None if r['RATED'] is None else bool(r['RATED']), released=None if r['RELEASED'] is None else bool(r['RELEASED']),
                streaming_available={'Yes': True, 'No': False}.get(r['STREAMING']), personal_rating_scaled=r['FILM_RATING_SCALED'],
                release_date=r['FILM_RELEASE_DATE'] or '', likes_per_watch=r['LIKES_PER_WATCH'], fans_per_watch=r['FANS_PER_WATCH'],
                personal_vs_letterboxd=r['MY_RATING_VS_LB'], algo_vs_letterboxd=r['ALGO_SCORE_VS_LB'],
                priority=k in priority, on_watchlist=k in watchlist) for k, r in snapshots.items()], batch_size=500)
            ImportAudit.objects.create(source=str(source), details=details, successful=True)
        self.stdout.write(self.style.SUCCESS(f'Imported {len(ids)} films and {len(snapshots)} snapshot entries; {len(watchlist - set(snapshots))} watchlist IDs are outside the snapshot.'))
