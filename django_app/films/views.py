from django.core.paginator import Paginator
from django.db.models import F, Q
from django.shortcuts import render
from .models import FilmSnapshot


def watchlist(request):
    films = FilmSnapshot.objects.filter(on_watchlist=True)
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
