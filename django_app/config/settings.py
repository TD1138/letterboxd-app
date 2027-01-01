import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
SECRET_KEY = os.environ.get('DJANGO_SECRET_KEY', 'local-development-only')
DEBUG = True
ALLOWED_HOSTS = ['localhost', '127.0.0.1', 'testserver']
INSTALLED_APPS = ['django.contrib.contenttypes', 'django.contrib.staticfiles', 'films']
MIDDLEWARE = ['django.middleware.security.SecurityMiddleware', 'django.middleware.common.CommonMiddleware', 'django.middleware.csrf.CsrfViewMiddleware', 'django.middleware.clickjacking.XFrameOptionsMiddleware']
ROOT_URLCONF = 'config.urls'
TEMPLATES = [{'BACKEND': 'django.template.backends.django.DjangoTemplates', 'APP_DIRS': True, 'OPTIONS': {'context_processors': ['django.template.context_processors.request']}}]
WSGI_APPLICATION = 'config.wsgi.application'
if os.environ.get('DJANGO_TEST_SQLITE') == '1':
    DATABASES = {'default': {'ENGINE': 'django.db.backends.sqlite3', 'NAME': BASE_DIR / 'test-local.sqlite3'}}
else:
    DATABASES = {'default': {'ENGINE': 'django.db.backends.postgresql', 'NAME': os.environ.get('POSTGRES_DB', 'letterboxd'), 'USER': os.environ.get('POSTGRES_USER', 'letterboxd'), 'PASSWORD': os.environ.get('POSTGRES_PASSWORD', 'local-development-only'), 'HOST': os.environ.get('POSTGRES_HOST', 'localhost'), 'PORT': '5432'}}
STATIC_URL = 'static/'
DEFAULT_AUTO_FIELD = 'django.db.models.BigAutoField'
POSTER_ROOT = os.environ.get('POSTER_ROOT', str(BASE_DIR.parent / 'db' / 'posters'))
PORTRAIT_ROOT = os.environ.get('PORTRAIT_ROOT', str(Path(POSTER_ROOT).parent / 'portraits'))
LEGACY_DB_PATH = os.environ.get('LEGACY_DB_PATH', str(BASE_DIR.parent / 'db' / 'lb-film-local.db'))
