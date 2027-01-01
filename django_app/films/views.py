import re
from django.core.paginator import Paginator
from django.db.models import Count, F, Q
from django.shortcuts import get_object_or_404, render
from django.http import Http404
from .models import DiaryEntry, Film, FilmSnapshot, ImportAudit, PeopleImportReport, PersonCompletion, PersonalRanking, RankingOverride, YearCompletion


def watchlist(request):
    films = FilmSnapshot.objects.select_related('canonical_film')
    scope = request.GET.get('scope', 'watchlist')
    if scope not in ('watchlist', 'other', 'all'):
        scope = 'watchlist'
    if scope != 'all':
        films = films.filter(on_watchlist=scope == 'watchlist')
    query = request.GET.get('q', '').strip()
    if query:
        films = films.filter(Q(title__icontains=query) | Q(genre__icontains=query))
    if request.GET.get('priority') == '1':
        films = films.filter(priority=True)
    filters = {}
    for name, field in [('seen', 'seen'), ('rated', 'rated'), ('released', 'released'), ('streaming', 'streaming_available')]:
        value = request.GET.get(name, '')
        filters[name] = value if value in ('yes', 'no') else ''
        if filters[name]:
            films = films.filter(**{field: filters[name] == 'yes'})
    genre = request.GET.get('genre', '').strip()
    service = request.GET.get('service', '').strip()
    if genre:
        films = films.filter(genre__iregex=r'(^|/)\s*' + re.escape(genre) + r'\s*(/|$)')
    if service:
        films = films.filter(streaming__iregex=r'(^|,)\s*' + re.escape(service) + r'\s*(,|$)')
    max_runtime = request.GET.get('runtime', '')
    if max_runtime not in ('90', '100', '120', '180'):
        max_runtime = ''
    if max_runtime:
        films = films.filter(runtime__lte=int(max_runtime))
    year_from, year_to = request.GET.get('year_from', '').strip(), request.GET.get('year_to', '').strip()
    if year_from.isdigit() and len(year_from) <= 4:
        films = films.filter(year__gte=int(year_from))
    else:
        year_from = ''
    if year_to.isdigit() and len(year_to) <= 4:
        films = films.filter(year__lte=int(year_to))
    else:
        year_to = ''
    sort = request.GET.get('sort', 'score')
    sorts = {'score': ('algo_score', True), 'title': ('title', False), 'year': ('year', True),
        'rating': ('letterboxd_rating', True), 'my_rating': ('personal_rating_scaled', True),
        'watches': ('watch_count', True), 'likes': ('likes_per_watch', True), 'fans': ('fans_per_watch', True),
        'my_vs_lb': ('personal_vs_letterboxd', True), 'algo_vs_lb': ('algo_vs_letterboxd', True),
        'release_date': ('release_date', True)}
    if sort not in sorts:
        sort = 'score'
    sort_field, descending = sorts[sort]
    if request.GET.get('reverse') == '1':
        descending = not descending
    order = F(sort_field).desc(nulls_last=True) if descending else F(sort_field).asc(nulls_last=True)
    page = Paginator(films.order_by(order, 'film_id'), 48).get_page(request.GET.get('page'))
    params = request.GET.copy()
    params.pop('page', None)
    values = FilmSnapshot.objects.order_by().values_list('genre', 'streaming').distinct()
    genres, services = set(), set()
    for genres_text, services_text in values:
        genres.update(part.strip() for part in genres_text.split('/') if part.strip())
        services.update(part.strip() for part in services_text.split(',') if part.strip() and part.strip().lower() not in ('none', 'rental'))
    return render(request, 'films/watchlist.html', {'page': page, 'query': query, 'sort': sort,
        'scope': scope, 'filters': filters, 'genre': genre, 'service': service, 'genres': sorted(genres),
        'services': sorted(services), 'runtime': max_runtime, 'year_from': year_from, 'year_to': year_to,
        'reverse': request.GET.get('reverse') == '1', 'priority': request.GET.get('priority') == '1', 'page_query': params.urlencode()})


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
        'last_success': ImportAudit.objects.filter(successful=True).order_by('-created_at', '-id').first(),
        'people_report': PeopleImportReport.objects.order_by('-created_at', '-id').first()})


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


def years(request):
    allowed = {'year': F('year').desc(), 'watched': F('films_watched').desc(nulls_last=True),
               'completion': F('percent_watched').desc(nulls_last=True), 'total': F('total_films').desc(nulls_last=True),
               'rating': F('personal_rating_mean').desc(nulls_last=True)}
    sort = request.GET.get('sort', 'year')
    if sort not in allowed:
        sort = 'year'
    return render(request, 'films/years.html', {'years': YearCompletion.objects.order_by(allowed[sort], '-year'), 'sort': sort})


def year_detail(request, year):
    summary = get_object_or_404(YearCompletion, year=year)
    entries = FilmSnapshot.objects.filter(year=year).select_related('canonical_film', 'canonical_film__personal_ranking', 'canonical_film__personal_rating').order_by('title', 'film_id')
    status = request.GET.get('status', 'all')
    if status == 'watched':
        entries = entries.filter(seen=True)
    elif status == 'watchlist':
        entries = entries.filter(on_watchlist=True)
    else:
        status = 'all'
    params = request.GET.copy()
    params.pop('page', None)
    return render(request, 'films/year_detail.html', {'summary': summary, 'page': Paginator(entries, 50).get_page(request.GET.get('page')), 'status': status, 'page_query': params.urlencode()})


def people(request, role):
    if role not in ('actor', 'director'):
        raise Http404
    entries = PersonCompletion.objects.filter(role=role)
    query = request.GET.get('q', '').strip()
    if query:
        entries = entries.filter(name__icontains=query)
    allowed = {'total': F('total_films').desc(nulls_last=True), 'watched': F('films_watched').desc(nulls_last=True),
        'completion': F('percent_watched').desc(nulls_last=True), 'rating': F('personal_rating_mean').desc(nulls_last=True),
        'name': F('name').asc()}
    sort = request.GET.get('sort', 'total')
    if sort not in allowed:
        sort = 'total'
    page = Paginator(entries.order_by(allowed[sort], 'name', 'source_person_id'), 48).get_page(request.GET.get('page'))
    params = request.GET.copy()
    params.pop('page', None)
    return render(request, 'films/people.html', {'role': role, 'page': page, 'query': query, 'sort': sort, 'page_query': params.urlencode()})


def person_detail(request, role, person_id):
    if role not in ('actor', 'director'):
        raise Http404
    person = get_object_or_404(PersonCompletion, role=role, source_person_id=person_id)
    entries = person.film_rows.select_related('film').order_by(F('personal_rating_scaled').desc(nulls_last=True), F('algo_score').desc(nulls_last=True), 'film__title', 'id')
    status = request.GET.get('status', 'all')
    if status == 'rated':
        entries = entries.filter(personal_rating_scaled__isnull=False)
    elif status == 'unrated':
        entries = entries.filter(personal_rating_scaled__isnull=True)
    else:
        status = 'all'
    page = Paginator(entries, 50).get_page(request.GET.get('page'))
    params = request.GET.copy()
    params.pop('page', None)
    return render(request, 'films/person_detail.html', {'person': person, 'page': page, 'status': status, 'page_query': params.urlencode()})


def film_detail(request, film_id):
    film = get_object_or_404(Film.objects.select_related('snapshot', 'model_explanation', 'personal_rating', 'personal_ranking'), pk=film_id)
    explanation = getattr(film, 'model_explanation', None)
    contributions = []
    if explanation:
        contributions = sorted(explanation.contributions.items(), key=lambda item: abs(item[1]), reverse=True)
    return render(request, 'films/film_detail.html', {'film': film, 'explanation': explanation, 'contributions': contributions})
