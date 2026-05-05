from export_utils import unzip_letterboxd_downloads, set_latest_export, cleanup_exports_folder, refresh_core_tables
from enrichment_utils import ingest_new_films, ingest_new_people
from error_utils import correct_all_errors
from update_utils import update_oldest_records, update_most_popular_films, update_letterboxd_top_250, update_recent_films, update_upcoming_films
from algo_utils import run_algo
from letterboxd_utils import get_letterboxd_top_250
from precompute_tables import precompute_tables
from gcp_utils import download_db, upload_db, backup_db
from image_utils import update_images
from manual_export_utils import wait_for_manual_letterboxd_export
import sys
from datetime import date, datetime

import warnings
warnings.filterwarnings("ignore")

update_start = datetime.now()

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
# ingest_new_people()
correct_all_errors()
get_letterboxd_top_250()
update_oldest_records()
update_most_popular_films()
update_letterboxd_top_250()
update_recent_films()
update_upcoming_films()
update_images()
run_algo()
precompute_tables()
cleanup_exports_folder()
upload_db()
if date.today().weekday() == 0:
    backup_db()

update_end = datetime.now()

update_total_seconds = update_end - update_start

print('Update finished at {} and took {} seconds'.format(update_end.strftime('%Y-%m-%d %H:%M'), update_total_seconds))