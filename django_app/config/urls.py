from django.urls import path
from django.conf import settings
from django.views.static import serve
from films import views

urlpatterns = [
    path('', views.watchlist, name='watchlist'),
    path('audit/', views.audit, name='audit'),
    path('diary/', views.diary, name='diary'),
    path('rankings/', views.rankings, name='rankings'),
    path('years/', views.years, name='years'),
    path('years/<int:year>/', views.year_detail, name='year_detail'),
    path('films/<int:film_id>/', views.film_detail, name='film_detail'),
    path('people/<str:role>/', views.people, name='people'),
    path('people/<str:role>/<int:person_id>/', views.person_detail, name='person_detail'),
    path('posters/<path:path>', serve, {'document_root': settings.POSTER_ROOT}, name='poster'),
    path('portraits/<path:path>', serve, {'document_root': settings.PORTRAIT_ROOT}, name='portrait'),
]
