import sqlite3
import tempfile
from contextlib import closing
from datetime import date
from pathlib import Path
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import Client, TestCase
from .models import DiaryEntry, DiaryIdentifier, Film, FilmSnapshot, ImportAudit, ModelExplanation, PeopleImportReport, PersonCompletion, PersonFilmSnapshot, PersonalRanking, RankingOverride, RankingProposal, YearCompletion
from .management.commands.import_film_snapshot import poster_name
from .diary_statistics import daily_rolling_series, diary_trends


class SnapshotTests(TestCase):
    def test_legacy_poster_name_preserves_case_information(self):
        self.assertEqual(poster_name('f_00AbC'), 'f_00a_bc_.jpg')
        self.assertEqual(poster_name('f_../bad'), '')

    def make_source(self, directory, duplicate=False):
        path = Path(directory) / 'source.db'
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('CREATE TABLE precomputed_all_films (FILM_ID TEXT, FILM_TITLE TEXT, LETTERBOXD_URL TEXT, FILM_YEAR INTEGER, FILM_RUNTIME REAL, ALL_FILM_GENRES TEXT, STREAMING_SERVICES TEXT, ALGO_SCORE REAL, FILM_RATING REAL, FILM_WATCH_COUNT INTEGER, SEEN INTEGER, PRIORITY_WATCHLIST INTEGER)')
            conn.execute('CREATE TABLE WATCHLIST (FILM_ID TEXT)')
            conn.execute('CREATE TABLE WATCHED (FILM_ID TEXT)')
            conn.execute('CREATE TABLE PRIORITY_WATCHLIST (FILM_ID TEXT)')
            conn.execute('CREATE TABLE FILM_TITLE (FILM_ID TEXT, FILM_TITLE TEXT, LETTERBOXD_URL TEXT)')
            conn.execute('CREATE TABLE FILM_YEAR (FILM_ID TEXT, FILM_YEAR INTEGER)')
            conn.execute('CREATE TABLE CONTENT_TYPE (FILM_ID TEXT, CONTENT_TYPE TEXT)')
            conn.execute("INSERT INTO FILM_TITLE VALUES ('f_1','Example','https://letterboxd.com/film/example/')")
            conn.execute("INSERT INTO FILM_TITLE VALUES ('f_A','Missing TV','')")
            conn.execute("INSERT INTO CONTENT_TYPE VALUES ('f_A','tv')")
            conn.execute("INSERT INTO WATCHLIST VALUES ('f_A')")
            conn.execute("INSERT INTO PRIORITY_WATCHLIST VALUES ('f_1')")
            conn.execute("INSERT INTO precomputed_all_films VALUES ('f_1','Example','https://letterboxd.com/film/example/',2020,100,'Drama','',4.2,3.8,100,0,1)")
            for column, kind in [('RATED', 'INTEGER'), ('RELEASED', 'INTEGER'), ('STREAMING', 'TEXT'), ('FILM_RATING_SCALED', 'REAL'), ('FILM_RELEASE_DATE', 'TEXT'), ('LIKES_PER_WATCH', 'REAL'), ('FANS_PER_WATCH', 'REAL'), ('MY_RATING_VS_LB', 'REAL'), ('ALGO_SCORE_VS_LB', 'REAL')]:
                conn.execute(f'ALTER TABLE precomputed_all_films ADD COLUMN {column} {kind}')
            conn.execute("UPDATE precomputed_all_films SET RATED=0, RELEASED=1, STREAMING='Yes', STREAMING_SERVICES='Netflix, Amazon Prime Video'")
            if duplicate:
                conn.execute('INSERT INTO precomputed_all_films SELECT * FROM precomputed_all_films')
            conn.execute("INSERT INTO WATCHLIST VALUES ('f_1')")
            conn.commit()
        return str(path)

    def test_import_is_repeatable_and_searchable(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory)
            call_command('import_film_snapshot', source=source, verbosity=0)
            original_id = Film.objects.get(legacy_id='f_1').pk
            call_command('import_film_snapshot', source=source, verbosity=0)
        self.assertEqual(FilmSnapshot.objects.count(), 1)
        self.assertEqual(Film.objects.get(legacy_id='f_1').pk, original_id)
        self.assertContains(self.client.get('/', {'q': 'Drama', 'priority': '1'}), 'Example')
        self.assertNotContains(self.client.get('/', {'q': 'Comedy'}), 'Example')
        self.assertContains(self.client.get('/audit/'), 'Missing TV')
        self.assertContains(self.client.get('/audit/'), 'tv: 1')
        self.assertContains(self.client.get('/', {'genre': 'Drama', 'service': 'Netflix', 'released': 'yes'}), 'Example')
        self.assertNotContains(self.client.get('/', {'genre': 'Drama', 'service': 'Prime'}), 'Example')
        self.assertNotContains(self.client.get('/', {'rated': 'yes'}), 'Example')
        self.assertNotContains(self.client.get('/', {'runtime': '90'}), 'Example')

    def test_invalid_source_preserves_existing_snapshot(self):
        FilmSnapshot.objects.create(film_id='existing', title='Existing')
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory, duplicate=True)
            with self.assertRaises(CommandError):
                call_command('import_film_snapshot', source=source, verbosity=0)
        self.assertTrue(FilmSnapshot.objects.filter(pk='existing').exists())
        self.assertFalse(ImportAudit.objects.latest('id').successful)


class PersonalDataTests(TestCase):
    def make_source(self, directory, missing_film=False):
        path = Path(directory) / 'personal.db'
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('CREATE TABLE DIARY (FILM_ID TEXT, WATCH_DATE TEXT, WATCH_ORDER_DAY INTEGER, FILM_RATING REAL, TAGS TEXT, FIRST_TIME_WATCH INTEGER, IS_NARRATIVE_FEATURE INTEGER)')
            conn.execute('CREATE TABLE DIARY_ID_LOOKUP (FILM_ID TEXT, DIARY_ID TEXT)')
            conn.execute('CREATE TABLE PERSONAL_RANKING (FILM_ID TEXT, FILM_POSITION INTEGER)')
            conn.execute('CREATE TABLE PERSONAL_RATING (FILM_ID TEXT, FILM_RATING_BASIC REAL, FILM_RATING_SCALED REAL, FILM_RATING_PERCENT REAL)')
            conn.execute('CREATE TABLE LOCAL_RANKING_OVERRIDES (FILM_ID TEXT, PROPOSED_POSITION INTEGER, PROPOSED_RATING_SCALED REAL, SOURCE TEXT, CREATED_AT TEXT)')
            film_id = 'missing' if missing_film else 'f_1'
            conn.execute('INSERT INTO DIARY VALUES (?, ?, 1, 4, ?, 1, 1)', (film_id, '2020-01-01', ''))
            conn.execute('INSERT INTO DIARY VALUES (?, ?, 1, 5, ?, 0, 1)', (film_id, '2021-01-01', 'rewatch'))
            conn.executemany('INSERT INTO DIARY_ID_LOOKUP VALUES (?, ?)', [(film_id, 'a'), (film_id, 'b')])
            conn.execute('INSERT INTO PERSONAL_RANKING VALUES (?, 5)', (film_id,))
            conn.execute('INSERT INTO PERSONAL_RATING VALUES (?, 4, 4.5, 0.9)', (film_id,))
            conn.execute('INSERT INTO LOCAL_RANKING_OVERRIDES VALUES (?, 3, 4.7, ?, ?)', (film_id, 'efr', '2025-01-01'))
            conn.commit()
        return str(path)

    def test_repeat_watches_and_proposal_are_imported_separately(self):
        film = Film.objects.create(legacy_id='f_1', title='Example')
        RankingProposal.objects.create(film=film, proposed_position=4)
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory)
            call_command('import_personal_data', source=source, verbosity=0)
            call_command('import_personal_data', source=source, verbosity=0)
        self.assertEqual(DiaryEntry.objects.count(), 2)
        self.assertEqual(DiaryIdentifier.objects.count(), 2)
        self.assertEqual(PersonalRanking.objects.get().position, 5)
        self.assertEqual(RankingOverride.objects.get().proposed_position, 3)
        self.assertEqual(RankingProposal.objects.get().proposed_position, 4)
        self.assertContains(self.client.get('/diary/'), 'Rewatch')
        self.assertContains(self.client.get('/rankings/'), 'Legacy proposal: #3')

    def test_unmatched_film_does_not_replace_imported_data(self):
        film = Film.objects.create(legacy_id='f_1', title='Example')
        PersonalRanking.objects.create(film=film, position=5)
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory, missing_film=True)
            with self.assertRaises(CommandError):
                call_command('import_personal_data', source=source, verbosity=0)
        self.assertEqual(PersonalRanking.objects.get().position, 5)


class YearCompletionTests(TestCase):
    def make_source(self, directory, duplicate=False):
        path = Path(directory) / 'years.db'
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('CREATE TABLE precomputed_year_completion (FILM_YEAR INTEGER, TOTAL_FILMS INTEGER, FILMS_WATCHED INTEGER, PERCENT_WATCHED REAL, FILMS_RATED INTEGER, PERCENT_RATED REAL, PERCENT_WATCHES_RATED REAL, LETTERBOXD_RATING_MEAN REAL, MY_RATING_MEAN REAL, LETTERBOXD_WATCH_COUNT REAL, LETTERBOXD_WATCHES_PER_FILM REAL, LETTERBOXD_WATCH_COUNT_WATCHED REAL, LETTERBOXD_WATCH_COUNT_WATCHED_PERCENT REAL)')
            conn.execute('INSERT INTO precomputed_year_completion VALUES (2020, 2, 1, 0.5, 1, 0.5, 1, 3.5, 4, 1000, 500, 800, 0.8)')
            if duplicate:
                conn.execute('INSERT INTO precomputed_year_completion SELECT * FROM precomputed_year_completion')
            conn.commit()
        return str(path)

    def test_import_and_year_detail(self):
        film = Film.objects.create(legacy_id='f_1', title='Example', year=2020, letterboxd_url='https://boxd.it/1')
        FilmSnapshot.objects.create(film_id='f_1', canonical_film=film, title='Example', year=2020, letterboxd_url=film.letterboxd_url, seen=True)
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory)
            call_command('import_year_completion', source=source, verbosity=0)
            call_command('import_year_completion', source=source, verbosity=0)
        self.assertEqual(YearCompletion.objects.count(), 1)
        self.assertContains(self.client.get('/years/'), '50%')
        response = self.client.get('/years/2020/', {'status': 'watched'})
        self.assertContains(response, 'Example')
        self.assertContains(response, 'target="_blank" rel="noopener noreferrer"')
        self.assertNotContains(self.client.get('/years/2020/', {'status': 'watchlist'}), 'Example')

    def test_bad_snapshot_keeps_existing_years(self):
        YearCompletion.objects.create(year=1999)
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(CommandError):
                call_command('import_year_completion', source=self.make_source(directory, duplicate=True), verbosity=0)
        self.assertTrue(YearCompletion.objects.filter(pk=1999).exists())


class PeopleCompletionTests(TestCase):
    def make_source(self, directory, missing=False):
        path = Path(directory) / 'people.db'
        with closing(sqlite3.connect(path)) as conn:
            for role in ('actor', 'director'):
                conn.execute(f'CREATE TABLE precomputed_{role}_completion (PERSON_ID INTEGER, {role.upper()}_NAME TEXT, TOTAL_FILMS INTEGER, FILMS_WATCHED INTEGER, PERCENT_WATCHED REAL, FILMS_RATED INTEGER, PERCENT_RATED REAL, MY_RATING_MEAN REAL, LETTERBOXD_RATING_MEAN REAL, LETTERBOXD_WATCH_COUNT INTEGER, LETTERBOXD_WATCHES_PER_FILM REAL, TOP_FIVE_RATING REAL)')
                conn.execute(f'CREATE TABLE precomputed_{role}_film_level (PERSON_ID INTEGER, FILM_ID TEXT, WATCHED INTEGER, RATED INTEGER, FILM_RATING REAL, FILM_RATING_SCALED REAL, ALGO_SCORE REAL, FILM_POSITION REAL)')
                conn.execute(f'INSERT INTO precomputed_{role}_completion VALUES (1, ?, 2, 1, 0.5, 1, 0.5, 4, 3.5, 100, 50, 4)', (role.title(),))
                film_id = 'missing' if missing else 'f_1'
                conn.execute(f'INSERT INTO precomputed_{role}_film_level VALUES (1, ?, 1, 1, 3.5, 4, 3, 10)', (film_id,))
                conn.execute(f'INSERT INTO precomputed_{role}_film_level VALUES (1, ?, 1, 1, 3.5, 4, 3, 10)', (film_id,))
                conn.execute(f'INSERT INTO precomputed_{role}_film_level VALUES (2, ?, 0, 0, 3.5, NULL, 3, NULL)', (film_id,))
            conn.commit()
        return str(path)

    def test_import_people_preserves_rows_and_reports_scope(self):
        Film.objects.create(legacy_id='f_1', title='Example', letterboxd_url='https://boxd.it/1')
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory)
            call_command('import_people_completion', source=source, verbosity=0)
            call_command('import_people_completion', source=source, verbosity=0)
        self.assertEqual(PersonCompletion.objects.count(), 2)
        self.assertEqual(PersonFilmSnapshot.objects.count(), 4)
        report = PeopleImportReport.objects.latest('id')
        self.assertEqual(report.details['actor']['outside_summary'], 1)
        self.assertEqual(report.details['actor']['duplicate_person_film_pairs'], 1)
        self.assertContains(self.client.get('/people/actor/', {'q': 'Actor'}), 'Actor')
        self.assertContains(self.client.get('/people/actor/1/', {'status': 'rated'}), 'Example', count=2)
        self.assertNotContains(self.client.get('/people/actor/1/', {'status': 'unrated'}), 'Example')
        self.assertEqual(self.client.get('/people/producer/').status_code, 404)

    def test_unknown_film_preserves_previous_people(self):
        PersonCompletion.objects.create(role='actor', source_person_id=42, name='Existing')
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(CommandError):
                call_command('import_people_completion', source=self.make_source(directory, missing=True), verbosity=0)
        self.assertTrue(PersonCompletion.objects.filter(name='Existing').exists())


class ModelExplanationTests(TestCase):
    def make_source(self, directory, duplicate=False):
        path = Path(directory) / 'shap.db'
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('CREATE TABLE FILM_SHAP_VALUES (FILM_ID TEXT, BASE_VALUE REAL, DRAMA REAL, HORROR REAL, PREDICTION REAL)')
            conn.execute("INSERT INTO FILM_SHAP_VALUES VALUES ('f_1', 0.1, 0.3, -0.2, 0.2)")
            if duplicate:
                conn.execute('INSERT INTO FILM_SHAP_VALUES SELECT * FROM FILM_SHAP_VALUES')
            conn.commit()
        return str(path)

    def test_import_and_display_explanation(self):
        film = Film.objects.create(legacy_id='f_1', title='Example')
        FilmSnapshot.objects.create(film_id='f_1', canonical_film=film, title='Example', on_watchlist=True)
        with tempfile.TemporaryDirectory() as directory:
            source = self.make_source(directory)
            call_command('import_model_explanations', source=source, verbosity=0)
            call_command('import_model_explanations', source=source, verbosity=0)
        self.assertEqual(ModelExplanation.objects.count(), 1)
        response = self.client.get(f'/films/{film.id}/')
        self.assertContains(response, 'DRAMA')
        self.assertContains(response, 'Lowers prediction')
        self.assertContains(self.client.get('/'), f'/films/{film.id}/')

    def test_duplicate_import_rolls_back(self):
        film = Film.objects.create(legacy_id='f_1', title='Example')
        ModelExplanation.objects.create(film=film, base_value=42)
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(CommandError):
                call_command('import_model_explanations', source=self.make_source(directory, duplicate=True), verbosity=0)
        self.assertEqual(ModelExplanation.objects.get(film=film).base_value, 42)


class RankingProposalTests(TestCase):
    def setUp(self):
        self.film = Film.objects.create(legacy_id='candidate', title='Candidate', in_snapshot=True)
        DiaryEntry.objects.create(film=self.film, source_row=1, rating=None)
        other = Film.objects.create(legacy_id='ranked', title='Ranked')
        PersonalRanking.objects.create(film=other, position=1)

    def test_preview_save_remove_and_validation(self):
        self.assertContains(self.client.get('/rankings/queue/'), 'Candidate')
        response = self.client.get(f'/rankings/place/{self.film.id}/', {'position': '1'})
        self.assertContains(response, 'Ranked')
        self.assertContains(response, 'Candidate')
        self.assertContains(response, 'proposed-card')
        self.assertContains(response, 'Poster unavailable')
        self.client.post(f'/rankings/place/{self.film.id}/', {'position': '3'})
        self.assertFalse(RankingProposal.objects.exists())
        response = self.client.post(f'/rankings/place/{self.film.id}/', {'position': '1'})
        self.assertRedirects(response, '/rankings/')
        self.assertEqual(RankingProposal.objects.get(film=self.film).proposed_position, 1)
        self.assertEqual(PersonalRanking.objects.get().position, 1)
        self.assertNotContains(self.client.get('/rankings/queue/'), 'Candidate')
        self.assertEqual(self.client.get(f'/rankings/proposals/{self.film.id}/delete/').status_code, 405)
        self.client.post(f'/rankings/proposals/{self.film.id}/delete/')
        self.assertFalse(RankingProposal.objects.exists())

    def test_csrf_is_required_for_saving(self):
        response = Client(enforce_csrf_checks=True).post(f'/rankings/place/{self.film.id}/', {'position': '1'})
        self.assertEqual(response.status_code, 403)

    def test_comparison_groups_filter_by_year_genre_and_director(self):
        self.film.year = 2020
        self.film.save()
        FilmSnapshot.objects.create(film_id='candidate', canonical_film=self.film, title='Candidate', genre='drama/horror')
        ranked = Film.objects.get(legacy_id='ranked')
        ranked.year = 2020
        ranked.save()
        FilmSnapshot.objects.create(film_id='ranked', canonical_film=ranked, title='Ranked', genre='drama')
        other = Film.objects.create(legacy_id='other', title='Other film', year=2019)
        FilmSnapshot.objects.create(film_id='other', canonical_film=other, title='Other film', genre='comedy-drama')
        PersonalRanking.objects.create(film=other, position=2)
        director = PersonCompletion.objects.create(role='director', source_person_id=42, name='Director')
        PersonFilmSnapshot.objects.create(person=director, film=self.film)
        PersonFilmSnapshot.objects.create(person=director, film=ranked)
        PersonFilmSnapshot.objects.create(person=director, film=ranked)
        url = f'/rankings/place/{self.film.id}/'
        for group in ['year', 'genre:drama', f'director:{director.pk}']:
            response = self.client.get(url, {'position': '2', 'group': group})
            self.assertContains(response, 'Ranked')
            self.assertNotContains(response, 'Other film')
            self.assertContains(response, '1 ranked comparison films')
        self.assertContains(self.client.get(url, {'position': '2', 'group': 'director:invalid'}), 'Other film')


class DiaryTrendTests(TestCase):
    def test_full_window_and_zero_filled_days_match_legacy_calculation(self):
        rows = [{'watch_date': date(2025, 1, 1), 'movie_count': 1, 'movie_rating': 4},
                {'watch_date': date(2025, 1, 3), 'movie_count': 1, 'movie_rating': 2},
                {'watch_date': date(2025, 1, 7), 'movie_count': 0, 'movie_rating': None}]
        series = daily_rolling_series(rows)
        self.assertEqual(len(series), 7)
        self.assertIsNone(series[5]['count_7'])
        self.assertAlmostEqual(series[-1]['count_7'], 2 / 7)
        self.assertAlmostEqual(series[-1]['rating_7'], 6 / 7)
        self.assertIsNone(series[-1]['rating_28'])

    def test_trends_only_include_narrative_features_and_render(self):
        film = Film.objects.create(legacy_id='f_1', title='Example')
        DiaryEntry.objects.create(film=film, source_row=1, watch_date=date(2025, 1, 1), rating=4, narrative_feature=True)
        DiaryEntry.objects.create(film=film, source_row=2, watch_date=date(2025, 1, 1), rating=2, narrative_feature=True)
        DiaryEntry.objects.create(film=film, source_row=3, watch_date=date(2025, 1, 7), rating=5, narrative_feature=False)
        trends = diary_trends()
        self.assertAlmostEqual(trends['count']['latest_7'], 2 / 7)
        self.assertAlmostEqual(trends['rating']['latest_7'], 3 / 7)
        self.assertContains(self.client.get('/diary/'), 'Viewing trends')
        self.assertContains(self.client.get('/diary/'), 'days without a rated feature count as zero')
