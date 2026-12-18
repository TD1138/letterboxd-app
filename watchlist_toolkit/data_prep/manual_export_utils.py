import os
import time
import shutil


def _get_zip_snapshot(target_dir):
    if not os.path.exists(target_dir):
        os.makedirs(target_dir, exist_ok=True)
    return {
        file_name: os.path.getmtime(os.path.join(target_dir, file_name))
        for file_name in os.listdir(target_dir)
        if file_name.lower().endswith(".zip")
    }


def wait_for_manual_letterboxd_export(
    check_minutes=5,
    timeout_minutes=120,
):
    raw_exports_dir = os.path.join(os.getenv("PROJECT_PATH"), "db", "raw_exports")
    download_folder = (
        os.getenv("PROJECT_PATH")[: os.getenv("PROJECT_PATH").find("Desktop")] + "Downloads"
    )
    initial_snapshot = _get_zip_snapshot(download_folder)
    timeout_seconds = timeout_minutes * 60
    start_ts = time.time()

    export_link = os.getenv("LETTERBOXD_EXPORT_LINK", "LETTERBOXD_EXPORT_LINK missing")
    print("Manual Letterboxd export required.")
    print(f"1) Open and trigger export from: {export_link}")
    print(f"2) Waiting for new zip in: {download_folder}")
    print(
        f"Polling every {check_minutes} minutes for up to {timeout_minutes} minutes..."
    )

    while (time.time() - start_ts) < timeout_seconds:
        time.sleep(check_minutes * 60)
        current_snapshot = _get_zip_snapshot(download_folder)

        new_or_updated = [
            file_name
            for file_name, modified_ts in current_snapshot.items()
            if (file_name not in initial_snapshot
            or modified_ts > initial_snapshot[file_name])
            and 'letterboxd' in file_name
        ]
        if new_or_updated:
            newest_file = sorted(
                new_or_updated,
                key=lambda file_name: current_snapshot[file_name],
                reverse=True,
            )[0]
            print(f"Detected exported zip: {newest_file}")
            shutil.move(
                os.path.join(download_folder, newest_file),
                os.path.join(raw_exports_dir, newest_file),
            )
            print(f"Moved zip to: {os.path.join(raw_exports_dir, newest_file)}")
            return

    raise TimeoutError(
        f"No new export zip detected in {timeout_minutes} minutes. Stopping update."
    )
