@REM cd C:/Users/tomdevine/desktop/dev/PersonalProjects/letterboxd-app
call letterboxd-env/scripts/activate
cd watchlist_toolkit/streamlit
streamlit run archive/LetterboxdApp.py --server.port 8562 --server.baseUrlPath "LegacyLetterboxdApp"