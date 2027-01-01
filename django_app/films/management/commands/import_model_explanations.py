import math
import sqlite3
from contextlib import closing
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from films.models import Film, ModelExplanation


class Command(BaseCommand):
    help = 'Import stored legacy SHAP explanations without running or retraining the model.'

    def add_arguments(self, parser):
        parser.add_argument('--source', default=settings.LEGACY_DB_PATH)

    def handle(self, *args, **options):
        source = Path(options['source']).resolve()
        if not source.is_file():
            raise CommandError(f'Source database does not exist: {source}')
        film_ids = dict(Film.objects.filter(active=True).values_list('legacy_id', 'id'))
        try:
            with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                conn.execute('BEGIN')
                cursor = conn.execute('SELECT * FROM FILM_SHAP_VALUES')
                columns = [column[0] for column in cursor.description]
                if not {'FILM_ID', 'BASE_VALUE', 'PREDICTION'}.issubset(columns):
                    raise CommandError('SHAP table is missing required columns; no data was changed.')
                features = [name for name in columns if name not in ('FILM_ID', 'BASE_VALUE', 'PREDICTION')]
                seen = set()
                count = 0
                with transaction.atomic():
                    ModelExplanation.objects.all().delete()
                    batch = []
                    for row in cursor:
                        legacy_id = row['FILM_ID']
                        if legacy_id not in film_ids or legacy_id in seen:
                            raise CommandError(f'Unknown or duplicate film ID in SHAP table: {legacy_id!r}; no data was changed.')
                        seen.add(legacy_id)
                        for name in ['BASE_VALUE', 'PREDICTION'] + features:
                            value = row[name]
                            if value is not None and (not isinstance(value, (int, float)) or not math.isfinite(value)):
                                raise CommandError(f'Invalid numeric SHAP value for {legacy_id!r}, feature {name!r}; no data was changed.')
                        contributions = {name: row[name] for name in features if row[name] is not None}
                        batch.append(ModelExplanation(film_id=film_ids[legacy_id], base_value=row['BASE_VALUE'], prediction=row['PREDICTION'], contributions=contributions))
                        count += 1
                        if len(batch) >= 500:
                            ModelExplanation.objects.bulk_create(batch, batch_size=500)
                            batch = []
                    if not count:
                        raise CommandError('SHAP table is empty; no data was changed.')
                    if batch:
                        ModelExplanation.objects.bulk_create(batch, batch_size=500)
        except sqlite3.Error as exc:
            raise CommandError(f'Could not read SHAP data: {exc}') from exc
        self.stdout.write(self.style.SUCCESS(f'Imported model explanations for {count} films ({len(features)} features).'))
