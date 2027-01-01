from django.db import models


class Film(models.Model):
    legacy_id = models.CharField(max_length=100, unique=True)
    title = models.TextField(blank=True)
    letterboxd_url = models.TextField(blank=True)
    year = models.IntegerField(null=True)
    content_type = models.CharField(max_length=100, blank=True)
    watched = models.BooleanField(default=False)
    on_watchlist = models.BooleanField(default=False)
    priority = models.BooleanField(default=False)
    in_snapshot = models.BooleanField(default=False)
    active = models.BooleanField(default=True)
    poster_path = models.TextField(blank=True)

    class Meta:
        ordering = ['title', 'id']


class ImportAudit(models.Model):
    created_at = models.DateTimeField(auto_now_add=True)
    source = models.TextField()
    details = models.JSONField(default=dict)
    successful = models.BooleanField(default=False)


class DiaryEntry(models.Model):
    film = models.ForeignKey(Film, on_delete=models.PROTECT, related_name='diary_entries')
    source_row = models.BigIntegerField(unique=True)
    watch_date = models.DateField(null=True)
    watch_order_day = models.IntegerField(null=True)
    rating = models.FloatField(null=True)
    tags = models.TextField(blank=True)
    first_time_watch = models.BooleanField(null=True)
    narrative_feature = models.BooleanField(null=True)


class DiaryIdentifier(models.Model):
    film = models.ForeignKey(Film, on_delete=models.PROTECT, related_name='diary_identifiers')
    source_row = models.BigIntegerField(unique=True)
    legacy_diary_id = models.TextField(blank=True)


class PersonalRanking(models.Model):
    film = models.OneToOneField(Film, on_delete=models.PROTECT, related_name='personal_ranking')
    position = models.IntegerField(null=True)


class PersonalRating(models.Model):
    film = models.OneToOneField(Film, on_delete=models.PROTECT, related_name='personal_rating')
    basic = models.FloatField(null=True)
    scaled = models.FloatField(null=True)
    percent = models.FloatField(null=True)


class RankingOverride(models.Model):
    film = models.OneToOneField(Film, on_delete=models.PROTECT, related_name='ranking_override')
    proposed_position = models.IntegerField(null=True)
    proposed_rating_scaled = models.FloatField(null=True)
    source = models.TextField(blank=True)
    source_created_at = models.TextField(blank=True)


class RankingProposal(models.Model):
    """A Django-local proposal; separate from imported Letterboxd and legacy data."""
    film = models.OneToOneField(Film, on_delete=models.PROTECT, related_name='ranking_proposal')
    proposed_position = models.PositiveIntegerField()
    updated_at = models.DateTimeField(auto_now=True)


class ModelExplanation(models.Model):
    """Imported SHAP values; prediction is the model's offset from Letterboxd."""
    film = models.OneToOneField(Film, on_delete=models.PROTECT, related_name='model_explanation')
    base_value = models.FloatField(null=True)
    prediction = models.FloatField(null=True)
    contributions = models.JSONField(default=dict)


class YearCompletion(models.Model):
    """Legacy precomputed year aggregates; refreshed as a single snapshot."""
    year = models.IntegerField(primary_key=True)
    total_films = models.IntegerField(null=True)
    films_watched = models.IntegerField(null=True)
    percent_watched = models.FloatField(null=True)
    films_rated = models.IntegerField(null=True)
    percent_rated = models.FloatField(null=True)
    percent_watches_rated = models.FloatField(null=True)
    letterboxd_rating_mean = models.FloatField(null=True)
    personal_rating_mean = models.FloatField(null=True)
    letterboxd_watch_count = models.FloatField(null=True)
    letterboxd_watches_per_film = models.FloatField(null=True)
    letterboxd_watch_count_watched = models.FloatField(null=True)
    letterboxd_watch_count_watched_percent = models.FloatField(null=True)


class PersonCompletion(models.Model):
    role = models.CharField(max_length=10)
    source_person_id = models.BigIntegerField()
    name = models.TextField()
    total_films = models.IntegerField(null=True)
    films_watched = models.IntegerField(null=True)
    percent_watched = models.FloatField(null=True)
    films_rated = models.IntegerField(null=True)
    percent_rated = models.FloatField(null=True)
    personal_rating_mean = models.FloatField(null=True)
    letterboxd_rating_mean = models.FloatField(null=True)
    letterboxd_watch_count = models.BigIntegerField(null=True)
    letterboxd_watches_per_film = models.FloatField(null=True)
    top_five_rating = models.FloatField(null=True)
    has_portrait = models.BooleanField(default=False)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['role', 'source_person_id'], name='unique_person_completion_role')]


class PersonFilmSnapshot(models.Model):
    person = models.ForeignKey(PersonCompletion, on_delete=models.CASCADE, related_name='film_rows')
    film = models.ForeignKey(Film, on_delete=models.PROTECT, related_name='person_snapshot_rows')
    watched = models.BooleanField(null=True)
    rated = models.BooleanField(null=True)
    letterboxd_rating = models.FloatField(null=True)
    personal_rating_scaled = models.FloatField(null=True)
    algo_score = models.FloatField(null=True)
    film_position = models.FloatField(null=True)


class PeopleImportReport(models.Model):
    created_at = models.DateTimeField(auto_now_add=True)
    source = models.TextField()
    details = models.JSONField(default=dict)


class FilmSnapshot(models.Model):
    """Read-only presentation snapshot, rebuilt from the legacy database."""
    film_id = models.CharField(max_length=100, primary_key=True)
    canonical_film = models.OneToOneField(Film, on_delete=models.CASCADE, null=True, related_name='snapshot')
    title = models.TextField()
    letterboxd_url = models.TextField(blank=True)
    year = models.IntegerField(null=True)
    runtime = models.FloatField(null=True)
    genre = models.TextField(blank=True)
    streaming = models.TextField(blank=True)
    algo_score = models.FloatField(null=True)
    letterboxd_rating = models.FloatField(null=True)
    watch_count = models.BigIntegerField(null=True)
    rated = models.BooleanField(null=True)
    released = models.BooleanField(null=True)
    streaming_available = models.BooleanField(null=True)
    personal_rating_scaled = models.FloatField(null=True)
    release_date = models.CharField(max_length=20, blank=True)
    likes_per_watch = models.FloatField(null=True)
    fans_per_watch = models.FloatField(null=True)
    personal_vs_letterboxd = models.FloatField(null=True)
    algo_vs_letterboxd = models.FloatField(null=True)
    seen = models.BooleanField(default=False)
    on_watchlist = models.BooleanField(default=False, db_index=True)
    priority = models.BooleanField(default=False)

    class Meta:
        ordering = ['title', 'film_id']
