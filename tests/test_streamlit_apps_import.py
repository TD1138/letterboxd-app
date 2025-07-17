import importlib

# If these imports fail the test suite will error, catching missing SQL files or bad renames

importlib.import_module('watchlist_toolkit.streamlit.EveryFilmRankedApp')
importlib.import_module('watchlist_toolkit.streamlit.LetterboxdExplorerApp') 