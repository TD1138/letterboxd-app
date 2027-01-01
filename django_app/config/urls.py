from django.urls import path
from django.conf import settings
from django.views.static import serve
from films import views

urlpatterns = [
    path('', views.watchlist, name='watchlist'),
    path('posters/<path:path>', serve, {'document_root': settings.POSTER_ROOT}, name='poster'),
]
