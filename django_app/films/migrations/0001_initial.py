from django.db import migrations, models

class Migration(migrations.Migration):
    initial = True
    dependencies = []
    operations = [migrations.CreateModel(name='FilmSnapshot', fields=[
        ('film_id', models.CharField(max_length=100, primary_key=True, serialize=False)),
        ('title', models.TextField()), ('letterboxd_url', models.TextField(blank=True)),
        ('year', models.IntegerField(null=True)), ('runtime', models.FloatField(null=True)),
        ('genre', models.TextField(blank=True)), ('streaming', models.TextField(blank=True)),
        ('algo_score', models.FloatField(null=True)), ('letterboxd_rating', models.FloatField(null=True)),
        ('watch_count', models.BigIntegerField(null=True)), ('seen', models.BooleanField(default=False)),
        ('on_watchlist', models.BooleanField(db_index=True, default=False)), ('priority', models.BooleanField(default=False)),
    ], options={'ordering': ['title', 'film_id']})]
