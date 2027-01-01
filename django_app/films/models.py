from django.db import models


class FilmSnapshot(models.Model):
    """Read-only presentation snapshot, rebuilt from the legacy database."""
    film_id = models.CharField(max_length=100, primary_key=True)
    title = models.TextField()
    letterboxd_url = models.TextField(blank=True)
    year = models.IntegerField(null=True)
    runtime = models.FloatField(null=True)
    genre = models.TextField(blank=True)
    streaming = models.TextField(blank=True)
    algo_score = models.FloatField(null=True)
    letterboxd_rating = models.FloatField(null=True)
    watch_count = models.BigIntegerField(null=True)
    seen = models.BooleanField(default=False)
    on_watchlist = models.BooleanField(default=False, db_index=True)
    priority = models.BooleanField(default=False)

    class Meta:
        ordering = ['title', 'film_id']
