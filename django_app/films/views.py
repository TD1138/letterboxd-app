from django.core.paginator import Paginator
from django.db.models import Count, F, Q
from django.shortcuts import get_object_or_404, render
from django.http import Http404
from .models import DiaryEntry, Film, FilmSnapshot, ImportAudit, PeopleImportReport, PersonCompletion, PersonalRanking, RankingOverride, YearCompletion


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
