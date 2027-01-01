from django.core.paginator import Paginator
from django.db.models import Count, F, Q
from django.shortcuts import render
from .models import DiaryEntry, Film, FilmSnapshot, ImportAudit, PersonalRanking, RankingOverride


def watchlist(request):
    films = FilmSnapshot.objects.filter(on_watchlist=True).select_related('canonical_film')
    query = request.GET.get('q', '').strip()
    if query:
        films = films.filter(Q(title__icontains=query) | Q(genre__icontains=query))
    if request.GET.get('priority') == '1':
        films = films.filter(priority=True)
    sort = request.GET.get('sort', 'score')
    sorts = {'score': F('algo_score').desc(nulls_last=True), 'title': F('title').asc(),
             'year': F('year').desc(nulls_last=True), 'rating': F('letterboxd_rating').desc(nulls_last=True)}
    if sort not in sorts:
        sort = 'score'
    page = Paginator(films.order_by(sorts[sort], 'film_id'), 48).get_page(request.GET.get('page'))
    params = request.GET.copy()
    params.pop('page', None)
    return render(request, 'films/watchlist.html', {'page': page, 'query': query, 'sort': sort, 'priority': request.GET.get('priority') == '1', 'page_query': params.urlencode()})


def audit(request):
    films = Film.objects.filter(active=True)
    counts = films.aggregate(total=Count('id'), watched=Count('id', filter=Q(watched=True)),
        watchlist=Count('id', filter=Q(on_watchlist=True)), priority=Count('id', filter=Q(priority=True)),
        in_snapshot=Count('id', filter=Q(in_snapshot=True)), missing_poster=Count('id', filter=Q(poster_path='')),
        unknown_type=Count('id', filter=Q(content_type='')))
    missing = films.filter(on_watchlist=True, in_snapshot=False).order_by('title', 'id')
    types = list(missing.values('content_type').annotate(total=Count('id')).order_by('-total', 'content_type'))
    page = Paginator(missing, 50).get_page(request.GET.get('page'))
    return render(request, 'films/audit.html', {'counts': counts, 'page': page, 'types': types,
        'latest': ImportAudit.objects.order_by('-created_at', '-id').first(),
        'last_success': ImportAudit.objects.filter(successful=True).order_by('-created_at', '-id').first()})


def diary(request):
    entries = DiaryEntry.objects.select_related('film').order_by(F('watch_date').desc(nulls_last=True), F('watch_order_day').desc(nulls_last=True), '-source_row')
    query = request.GET.get('q', '').strip()
    if query:
        entries = entries.filter(film__title__icontains=query)
    params = request.GET.copy()
    params.pop('page', None)
    return render(request, 'films/diary.html', {'page': Paginator(entries, 50).get_page(request.GET.get('page')), 'query': query, 'page_query': params.urlencode()})


def rankings(request):
    entries = PersonalRanking.objects.select_related('film', 'film__personal_rating', 'film__ranking_override').order_by(F('position').asc(nulls_last=True), 'film__title', 'film_id')
    query = request.GET.get('q', '').strip()
    if query:
        entries = entries.filter(film__title__icontains=query)
    params = request.GET.copy()
    params.pop('page', None)
    return render(request, 'films/rankings.html', {'page': Paginator(entries, 50).get_page(request.GET.get('page')), 'query': query, 'page_query': params.urlencode(), 'overrides': RankingOverride.objects.select_related('film').order_by('film__title')})
