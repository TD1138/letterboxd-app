import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase
from .models import FilmSnapshot


class SnapshotTests(TestCase):
    def make_source(self, directory, duplicate=False):
        path = Path(directory) / 'source.db'
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('CREATE TABLE precomputed_all_films (FILM_ID TEXT, FILM_TITLE TEXT, LETTERBOXD_URL TEXT, FILM_YEAR INTEGER, FILM_RUNTIME REAL, ALL_FILM_GENRES TEXT, STREAMING_SERVICES TEXT, ALGO_SCORE REAL, FILM_RATING REAL, FILM_WATCH_COUNT INTEGER, SEEN INTEGER, PRIORITY_WATCHLIST INTEGER)')
            conn.execute('CREATE TABLE WATCHLIST (FILM_ID TEXT)')
            conn.execute("INSERT INTO precomputed_all_films VALUES ('f_1','Example','https://letterboxd.com/film/example/',2020,100,'Drama','',4.2,3.8,100,0,1)")
            if duplicate:
                conn.execute('INSERT INTO precomputed_all_films SELECT * FROM precomputed_all_films')
            conn.execute("INSERT INTO WATCHLIST VALUES ('f_1')")
            conn.commit()
        return str(path)

    def test_import_is_repeatable_and_searchable(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory)
            call_command('import_film_snapshot', source=source, verbosity=0)
            call_command('import_film_snapshot', source=source, verbosity=0)
        self.assertEqual(FilmSnapshot.objects.count(), 1)
        self.assertContains(self.client.get('/', {'q': 'Drama', 'priority': '1'}), 'Example')
        self.assertNotContains(self.client.get('/', {'q': 'Comedy'}), 'Example')

    def test_invalid_source_preserves_existing_snapshot(self):
        FilmSnapshot.objects.create(film_id='existing', title='Existing')
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory, duplicate=True)
            with self.assertRaises(CommandError):
                call_command('import_film_snapshot', source=source, verbosity=0)
        self.assertTrue(FilmSnapshot.objects.filter(pk='existing').exists())
