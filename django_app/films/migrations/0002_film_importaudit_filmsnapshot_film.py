from django.db import migrations, models
import django.db.models.deletion


class Migration(migrations.Migration):
    dependencies = [('films', '0001_initial')]
    operations = [
        migrations.CreateModel(name='Film', fields=[
            ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
            ('legacy_id', models.CharField(max_length=100, unique=True)),
            ('title', models.TextField(blank=True)), ('letterboxd_url', models.TextField(blank=True)),
            ('year', models.IntegerField(null=True)), ('content_type', models.CharField(blank=True, max_length=100)),
            ('watched', models.BooleanField(default=False)), ('on_watchlist', models.BooleanField(default=False)),
            ('priority', models.BooleanField(default=False)), ('in_snapshot', models.BooleanField(default=False)),
            ('active', models.BooleanField(default=True)), ('poster_path', models.TextField(blank=True)),
        ], options={'ordering': ['title', 'id']}),
        migrations.CreateModel(name='ImportAudit', fields=[
            ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
            ('created_at', models.DateTimeField(auto_now_add=True)), ('source', models.TextField()),
            ('details', models.JSONField(default=dict)), ('successful', models.BooleanField(default=False)),
        ]),
        migrations.AddField(model_name='filmsnapshot', name='canonical_film', field=models.OneToOneField(null=True, on_delete=django.db.models.deletion.CASCADE, related_name='snapshot', to='films.film')),
    ]
