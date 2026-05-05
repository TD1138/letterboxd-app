from selenium_utils import download_letterboxd_zip
from export_utils import unzip_letterboxd_downloads, set_latest_export, cleanup_exports_folder, refresh_core_tables
from enrichment_utils import ingest_new_films
from algo_utils import run_algo
from precompute_tables import precompute_tables
from gcp_utils import download_db, upload_db
from manual_export_utils import wait_for_manual_letterboxd_export
import sys

import warnings
warnings.filterwarnings("ignore")

download_db()
skip_zip_download = len(sys.argv) > 1 and sys.argv[1] == 'nozip'

if skip_zip_download:
    print('Proceeding with daily update with no download of letterboxd zip file')
else:
    wait_for_manual_letterboxd_export(check_seconds=30)
    unzip_letterboxd_downloads()
    set_latest_export()
    refresh_core_tables()
ingest_new_films()
run_algo()
precompute_tables()
cleanup_exports_folder()
upload_db()