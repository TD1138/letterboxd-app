"""Diary trends matching the legacy Explorer's daily rolling calculations."""
from collections import deque
from datetime import timedelta
from math import ceil

from django.db.models import Avg, Count, Q

from .models import DiaryEntry


def daily_rolling_series(rows):
    """Fill missing days with zero and average each full 7/28-day window."""
    rows = list(rows)
    if not rows:
        return []
    by_date = {row['watch_date']: row for row in rows}
    start, end = min(by_date), max(by_date)
    windows = {(metric, days): deque(maxlen=days) for metric in ('count', 'rating') for days in (7, 28)}
    output = []
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        row = by_date.get(day, {})
        daily = {'count': row.get('movie_count') or 0, 'rating': row.get('movie_rating') or 0}
        point = {'date': day}
        for (metric, days), window in windows.items():
            window.append(daily[metric])
            point[f'{metric}_{days}'] = sum(window) / days if len(window) == days else None
        output.append(point)
    return output


def chart_data(series, metric):
    values = [point[f'{metric}_{days}'] for point in series for days in (7, 28) if point[f'{metric}_{days}'] is not None]
    maximum = max(values, default=0)
    ceiling = max(5 if metric == 'rating' else 1, ceil(maximum))
    width, height = 1000, 250
    divisor = max(len(series) - 1, 1)
    lines = {}
    for days in (7, 28):
        points = []
        for i, point in enumerate(series):
            value = point[f'{metric}_{days}']
            if value is not None:
                points.append(f'{i * width / divisor:.2f},{height - value * height / ceiling:.2f}')
        lines[days] = ' '.join(points)
    return {'line_7': lines[7], 'line_28': lines[28], 'maximum': ceiling,
            'latest_7': series[-1][f'{metric}_7'], 'latest_28': series[-1][f'{metric}_28']}


def diary_trends():
    rows = (DiaryEntry.objects.filter(watch_date__isnull=False).order_by().values('watch_date')
        .annotate(movie_count=Count('id', filter=Q(narrative_feature=True)),
                  movie_rating=Avg('rating', filter=Q(narrative_feature=True))))
    series = daily_rolling_series(rows)
    if not series:
        return None
    return {'start': series[0]['date'], 'end': series[-1]['date'],
            'count': chart_data(series, 'count'), 'rating': chart_data(series, 'rating')}
