from sklearn.preprocessing import StandardScaler
from scipy.sparse import hstack, csr_matrix

import sys
sys.path.insert(0, '../data_prep')
from sqlite_utils import table_to_df

algo_features = table_to_df('FILM_ALGO_SCORE')

ID_COL = "FILM_ID"
DROP_FEATURES = ['FILM_TITLE', 'FILM_TOP_250', 'FILM_RATING_SCALED', 'I_VS_LB', 'ALGO_SCORE']
NUM_WEIGHT = 0.35,
BIN_WEIGHT = 1.00,

numeric_cols = [
    "FILM_WATCH_COUNT",
    "FILM_RATING",
    "LIKES_PER_WATCH",
    "FANS_PER_WATCH",
    "FILM_RUNTIME",
    "FILM_YEAR",
    "DIRECTOR_MEAN_RATING",
    "DIRECTOR_TOTAL_FILMS",
    "DIRECTOR_PERCENT_WATCHED",
]

binary_cols = [x for x in algo_features.columns if x not in [ID_COL, *numeric_cols]]

film_ids = algo_features[ID_COL].to_numpy()

X_num = algo_features[numeric_cols].fillna(algo_features[numeric_cols].median())
X_bin = algo_features[binary_cols].fillna(0).astype(int)

scaler = StandardScaler()
X_num_scaled = scaler.fit_transform(algo_features[numeric_cols])
X_num_sparse = csr_matrix(X_num_scaled * NUM_WEIGHT)