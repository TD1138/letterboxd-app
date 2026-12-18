from pathlib import Path
import streamlit as st
from streamlit_extras.bottom_container import bottom
import numpy as np
import pandas as pd
from PIL import Image
from io import BytesIO
import os
import sqlite3 as sql
from datetime import datetime
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df, get_from_table
from watchlist_toolkit.data_prep.letterboxd_utils import desensitise_case
from watchlist_toolkit.utils.sql_loader import read_sql
from watchlist_toolkit.data_prep.export_utils import exportfile_to_df, convert_uri_to_id

# Load SQL files
all_film_titles_query = read_sql('all_film_titles_query')
all_features_query    = read_sql('all_features_query_efr')
keyword_query         = read_sql('keyword_query_efr')
top_actor_film_level_query = read_sql('top_actor_film_level_query')
unrated_diary_features = read_sql('unrated_diary_features')

GLOBAL_POSTER_WIDTH = 125
GLOBAL_SUBLIST_HALF_WINDOW = 50
GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING = False

st.set_page_config(page_title="Every Film Ranked", page_icon='..\\..\\db\\icons\\Letterboxd.png', layout="wide")

poster_dir = '..\\..\\db\\posters\\'

# Fragment alias for caching UI blocks across reruns
try:
    fragment = st.fragment  # Streamlit >= 1.31
except AttributeError:
    fragment = st.experimental_fragment  # older versions

# Toggle alias (prefer native toggle, fallback to checkbox)
try:
    _toggle_widget = st.toggle  # Streamlit >= 1.25
except AttributeError:
    _toggle_widget = st.checkbox

# Global style (inject once)

st.markdown("""
        <style>
               .block-container {
                    padding-top: 1rem;
                    padding-bottom: 1rem;
                    padding-left: 2rem;
                    padding-right: 2rem;
                }
        </style>
        """, unsafe_allow_html=True)

st.markdown("""
            <style>
                .big-font {
                    font-size:40px !important;
                    text-align: center;
                }
            </style>
            """, unsafe_allow_html=True)

ranking_columns = [
    'DIRECTOR_NAME',
    'FILM_YEAR',
    'FILM_DECADE',
    'COLLECTION_NAME',
    'RECENTLY_WATCHED',
    'FILM_GENRE',
    'ALL_FILM_GENRES',
    'GENRE_ACTION',
    'GENRE_ADVENTURE',
    'GENRE_ANIMATION',
    'GENRE_COMEDY',
    'GENRE_CRIME',
    'GENRE_DRAMA',
    'GENRE_FAMILY',
    'GENRE_FANTASY',
    'GENRE_HISTORY',
    'GENRE_HORROR',
    'GENRE_MUSIC',
    'GENRE_MYSTERY',
    'GENRE_ROMANCE',
    'GENRE_SCIENCE_FICTION',
    'GENRE_THRILLER',
    'GENRE_WAR',
    'GENRE_WESTERN'
]

LOCAL_OVERRIDE_TABLE = 'LOCAL_RANKING_OVERRIDES'


def _working_db_path():
    return os.getenv('WORKING_DB')


def ensure_local_override_table():
    db_path = _working_db_path()
    db_conn = sql.connect(db_path)
    create_statement = f"""
    CREATE TABLE IF NOT EXISTS {LOCAL_OVERRIDE_TABLE} (
        FILM_ID TEXT PRIMARY KEY,
        PROPOSED_POSITION INTEGER,
        PROPOSED_RATING_SCALED REAL,
        SOURCE TEXT,
        CREATED_AT TEXT
    )
    """
    db_conn.execute(create_statement)
    db_conn.commit()
    db_conn.close()


def get_local_overrides_df():
    db_path = _working_db_path()
    db_conn = sql.connect(db_path)
    query = f"""
    SELECT FILM_ID, PROPOSED_POSITION, PROPOSED_RATING_SCALED, SOURCE, CREATED_AT
    FROM {LOCAL_OVERRIDE_TABLE}
    """
    local_df = pd.read_sql(query, db_conn)
    db_conn.close()
    return local_df


def apply_local_overrides(base_df: pd.DataFrame, local_df: pd.DataFrame) -> pd.DataFrame:
    if len(local_df) == 0:
        return base_df.copy()
    merged = base_df.merge(
        local_df[['FILM_ID', 'PROPOSED_POSITION', 'PROPOSED_RATING_SCALED']],
        how='left',
        on='FILM_ID'
    )
    merged['FILM_POSITION'] = np.where(
        merged['PROPOSED_POSITION'].notnull(),
        merged['PROPOSED_POSITION'],
        merged['FILM_POSITION']
    )
    merged['FILM_RATING_SCALED'] = np.where(
        merged['PROPOSED_RATING_SCALED'].notnull(),
        merged['PROPOSED_RATING_SCALED'],
        merged['FILM_RATING_SCALED']
    )
    merged = merged.drop(columns=['PROPOSED_POSITION', 'PROPOSED_RATING_SCALED'])
    return merged


def upsert_local_override(film_id: str, proposed_position: int, proposed_rating_scaled: float, source: str = 'efr_app'):
    db_path = _working_db_path()
    created_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    db_conn = sql.connect(db_path)
    upsert_statement = f"""
    INSERT INTO {LOCAL_OVERRIDE_TABLE}
    (FILM_ID, PROPOSED_POSITION, PROPOSED_RATING_SCALED, SOURCE, CREATED_AT)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(FILM_ID) DO UPDATE SET
        PROPOSED_POSITION = excluded.PROPOSED_POSITION,
        PROPOSED_RATING_SCALED = excluded.PROPOSED_RATING_SCALED,
        SOURCE = excluded.SOURCE,
        CREATED_AT = excluded.CREATED_AT
    """
    db_conn.execute(
        upsert_statement,
        (film_id, int(proposed_position), float(proposed_rating_scaled), source, created_at)
    )
    db_conn.commit()
    db_conn.close()


if 'dfs' not in st.session_state:
    ensure_local_override_table()
    st.session_state['dfs'] = {}
    all_film_titles = select_statement_to_df(all_film_titles_query)
    st.session_state['dfs']['all_film_titles'] = all_film_titles
    eligible_watchlist_df = select_statement_to_df(all_features_query)
    keyword_df = select_statement_to_df(keyword_query)
    keyword_df['COUNT'] = 1
    keyword_df_wide = pd.pivot_table(keyword_df, values='COUNT', index=['FILM_ID'], columns=['KEYWORD']).fillna(0).reset_index()
    eligible_watchlist_df = eligible_watchlist_df.merge(keyword_df_wide, how='left', on='FILM_ID')
    top_actor_film_level_df = select_statement_to_df(top_actor_film_level_query)
    actor_lookup_df = top_actor_film_level_df.groupby(['PERSON_ID', 'ACTOR_NAME']).count().reset_index()
    actor_lookup_dict = {id:name for id, name in zip(actor_lookup_df['PERSON_ID'], actor_lookup_df['ACTOR_NAME'])}
    top_actor_film_level_df_wide = pd.pivot_table(top_actor_film_level_df, values='ACTOR_IN_FILM', index=['FILM_ID'], columns='PERSON_ID').fillna(0)
    top_actor_film_level_df_wide.columns = [actor_lookup_dict.get(x, x) for x in top_actor_film_level_df_wide.columns]
    eligible_watchlist_df = eligible_watchlist_df.merge(top_actor_film_level_df_wide, how='left', on='FILM_ID').fillna(0)
    st.session_state['dfs']['eligible_watchlist_base_df'] = eligible_watchlist_df.copy()
    local_overrides_df = get_local_overrides_df()
    st.session_state['dfs']['local_overrides_df'] = local_overrides_df
    eligible_watchlist_df = apply_local_overrides(eligible_watchlist_df, local_overrides_df)
    st.session_state['dfs']['eligible_watchlist_df'] = eligible_watchlist_df
    unrated_diary_features_df = select_statement_to_df(unrated_diary_features)
    if len(local_overrides_df) > 0:
        unrated_diary_features_df = unrated_diary_features_df[
            ~unrated_diary_features_df['FILM_ID'].isin(local_overrides_df['FILM_ID'])
        ].copy()
    st.session_state['dfs']['unrated_diary_features'] = unrated_diary_features_df
else:
    ensure_local_override_table()
    eligible_watchlist_df = st.session_state['dfs']['eligible_watchlist_df']
    all_film_titles = st.session_state['dfs']['all_film_titles']
    unrated_diary_features_df = st.session_state['dfs']['unrated_diary_features']
    local_overrides_df = st.session_state['dfs'].get('local_overrides_df', pd.DataFrame())

film_position_max = int(eligible_watchlist_df['FILM_POSITION'].max())

if 'highest_allowed_position' not in st.session_state:
    st.session_state['highest_allowed_position'] = 1

if 'lowest_allowed_position' not in st.session_state:
    st.session_state['lowest_allowed_position'] = film_position_max

if 'display_dash' not in st.session_state:
    st.session_state['display_dash'] = False
if 'ui_version' not in st.session_state:
    st.session_state['ui_version'] = 0

def reset_dash():
    st.session_state['display_dash'] = False
    st.session_state['highest_allowed_position'] = 1
    st.session_state['lowest_allowed_position'] = film_position_max
    # Collapse all manual toggles/expanders
    keys_to_delete = [k for k in list(st.session_state.keys()) if str(k).startswith('show_')]
    for k in keys_to_delete:
        del st.session_state[k]
    # Bump UI version to invalidate toggle keys
    st.session_state['ui_version'] = st.session_state.get('ui_version', 0) + 1


def set_selected_film(film_id: str):
    previous_film_id = st.session_state.get('selected_film_id')
    if previous_film_id != film_id:
        reset_dash()
    st.session_state['selected_film_id'] = film_id
    st.session_state['display_dash'] = True

def get_poster_path(film_id):
    poster_path = os.path.join(poster_dir, desensitise_case(film_id) + '.jpg')
    if not os.path.exists(poster_path):
        poster_path = os.path.join(poster_dir, 'f_00000.jpg')
    return poster_path

@st.cache_data(show_spinner=False)
def load_poster_bytes(film_id: str) -> bytes:
    poster_path = get_poster_path(film_id)
    with open(poster_path, "rb") as f:
        return f.read()

@fragment
def render_film_card(
    film_id: str,
    position,
    title: str,
    year,
    watch_count,
    lb_rating,
    my_rating,
    film_url=None,
    dim: bool = False,
    poster_width: int = 75,
):
    col1, col2, col3 = st.columns([0.8, 1.2, 2])
    with col1:
        if pd.isna(position):
            st.markdown('<p class="big-font"> - </p>', unsafe_allow_html=True)
        else:
            st.markdown(f'<p class="big-font"> {int(position)} </p>', unsafe_allow_html=True)
    with col2:
        poster_bytes = load_poster_bytes(film_id)
        if dim:
            poster_img = Image.open(BytesIO(poster_bytes)).convert("L").convert("RGB")
            st.image(poster_img, width=poster_width)
        else:
            st.image(poster_bytes, width=poster_width)
    with col3:
        safe_year = int(year) if not pd.isna(year) else "?"
        safe_watch_count = int(watch_count) if not pd.isna(watch_count) else 0
        safe_lb_rating = float(lb_rating) if not pd.isna(lb_rating) else 0.0
        safe_my_rating = float(my_rating) if not pd.isna(my_rating) else 0.0
        button_text = (
        f"**{title} ({safe_year})**\n\n\n"
        f"Watch Count: {safe_watch_count:,}\n\n"
        f"Letterboxd Rating: {safe_lb_rating}\n\n"
        f"My Rating: {safe_my_rating:.4}"
        )
        if film_url:
            st.markdown(
                f"""
                <a href="{film_url}" target="_blank" rel="noopener noreferrer" style="text-decoration:none; color:black;">
                <div style="
                height:{poster_width * 1.5}px;
                display:flex;
                align-items:center;
                ">
                <div style="
                border:1px solid #666;
                border-radius:8px;
                padding:10px;
                height:180px;
                width:100%;
                display:flex;
                flex-direction:column;
                justify-content:space-between;
                box-sizing:border-box;
                ">
                <div style="font-weight:bold;">
                {title} ({safe_year})
                </div>
                <div>
                <div style="margin-bottom:12px;">Watch Count: {safe_watch_count:,}</div>
                <div style="margin-bottom:12px;">Letterboxd Rating: {safe_lb_rating}</div>
                <div>My Rating: {safe_my_rating:.4f}</div>
                </div>
                </div>
                </div>
                </a>
                """,
                unsafe_allow_html=True,
                )
        else:
            st.write(f"**{title} ({safe_year})**")
            st.write(f"Watch Count: {safe_watch_count:,}")
            st.write(f"Letterboxd Rating: {safe_lb_rating}")
            st.write(f"My Rating: {safe_my_rating:.4}")

def display_film_grid(films_df):
    for row in films_df.itertuples(index=False):
        render_film_card(
            film_id=row.FILM_ID,
            position=int(row.FILM_POSITION),
            title=row.FILM_TITLE,
            year=int(row.FILM_YEAR),
            watch_count=int(row.FILM_WATCH_COUNT),
            lb_rating=float(row.FILM_RATING),
            my_rating=float(row.FILM_RATING_SCALED),
            film_url=row.LETTERBOXD_URL,
            poster_width=GLOBAL_POSTER_WIDTH,
        )

def should_draw_insertion_divider(row_position, proposed_position):
    row_position = float(row_position)
    proposed_position = float(proposed_position)

    if GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING:
        return row_position >= proposed_position

    return row_position <= proposed_position

def display_film_grid_annotated(
    films_df: pd.DataFrame,
    candidate_film_id: str = None,
    filtered_film_ids=None,
    proposed_position: int = None,
):
    if filtered_film_ids is None:
        filtered_film_ids = set()

    in_range_flags = [row.FILM_ID in filtered_film_ids for row in films_df.itertuples(index=False)]
    has_inside = any(in_range_flags)
    has_outside = any(not x for x in in_range_flags)
    prev_in_range = None
    has_no_in_range = not has_inside
    insertion_divider_drawn = False

    for row in films_df.itertuples(index=False):
        is_candidate = candidate_film_id is not None and row.FILM_ID == candidate_film_id
        in_range = row.FILM_ID in filtered_film_ids

        # If this sublist has zero in-range films, show insertion divider where the
        # proposed position would slot into the full ranked sublist.
        if (
            has_no_in_range
            and proposed_position is not None
            and not insertion_divider_drawn
            and should_draw_insertion_divider(row.FILM_POSITION, proposed_position)
        ):
            st.markdown(
                "<hr style='border: 1px solid #d9534f; margin-top: 8px; margin-bottom: 8px;' />",
                unsafe_allow_html=True,
            )
            insertion_divider_drawn = True

        # Draw a divider at each transition boundary:
        # outside -> in-range and in-range -> outside.
        if (not has_no_in_range) and prev_in_range is not None and in_range != prev_in_range:
            st.markdown(
                "<hr style='border: 1px solid #d9534f; margin-top: 8px; margin-bottom: 8px;' />",
                unsafe_allow_html=True,
            )

        if is_candidate:
            st.caption('Current film (proposed position)')

        render_film_card(
            film_id=row.FILM_ID,
            position=int(row.FILM_POSITION),
            title=row.FILM_TITLE,
            year=int(row.FILM_YEAR),
            watch_count=int(row.FILM_WATCH_COUNT),
            lb_rating=float(row.FILM_RATING),
            my_rating=float(row.FILM_RATING_SCALED),
            film_url=row.LETTERBOXD_URL,
            dim=(not in_range and not is_candidate),
            poster_width=GLOBAL_POSTER_WIDTH,
        )
        prev_in_range = in_range

    show_bottom_edge_divider = (
        not GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING
        and len(in_range_flags) > 0
        and in_range_flags[-1]
        and has_inside
        and has_outside
    )

    if (
        show_bottom_edge_divider
        or (has_no_in_range and proposed_position is not None and not insertion_divider_drawn)
    ):
        st.markdown(
            "<hr style='border: 1px solid #d9534f; margin-top: 8px; margin-bottom: 8px;' />",
            unsafe_allow_html=True,
        )

def format_sublist_label(column_name: str, column_value) -> str:
    if column_name == 'FILM_YEAR':
        name = f'Films from the Year {column_value}'
    elif column_name == 'FILM_DECADE':
        name = f'Films from the {column_value}'
    elif column_name == 'DIRECTOR_NAME':
        name = f'Films Directed by {column_value}'
    elif column_name == 'FILM_GENRE':
        name = f'Genre: {column_value}'
    elif column_name == 'ALL_FILM_GENRES':
        name = f'Genres: {column_value}'
    elif column_name == 'RECENTLY_WATCHED':
        name = 'Recently Watched Films'
    else:
        pretty_col = column_name.replace('GENRE_', '').replace('_', ' ').title()
        if str(column_value) in ['1', '1.0']:
            name = pretty_col
        else:
            name = f'{pretty_col}: {column_value}'
    return name

def limit_cards_around_position(
    films_df: pd.DataFrame,
    center_position: int,
    half_window: int = GLOBAL_SUBLIST_HALF_WINDOW,
) -> pd.DataFrame:
    if len(films_df) == 0:
        return films_df
    if 'FILM_POSITION' not in films_df.columns:
        return films_df.head(half_window * 2)

    ordered = films_df.sort_values('FILM_POSITION', ascending=GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING).reset_index(drop=True)
    nearest_idx = (ordered['FILM_POSITION'] - center_position).abs().idxmin()
    start_idx = max(0, int(nearest_idx) - half_window)
    end_idx = min(len(ordered), int(nearest_idx) + half_window)
    return ordered.iloc[start_idx:end_idx].reset_index(drop=True)

def limit_cards_from_position(
    films_df: pd.DataFrame,
    end_idx: int,
    window: int = 2*GLOBAL_SUBLIST_HALF_WINDOW,
) -> pd.DataFrame:
    if len(films_df) == 0:
        st.error(f"len(films_df) = {len(films_df)}")
        return films_df
    if 'FILM_POSITION' not in films_df.columns:
        st.error(f"'FILM_POSITION' not in films_df.columns")
        return films_df.tail(window)

    ordered = films_df.sort_values('FILM_POSITION', ascending=GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING).reset_index(drop=True)
    start_idx = end_idx - window
    return ordered.iloc[start_idx:end_idx].reset_index(drop=True)

def get_proposed_position(highest: int, lowest: int) -> int:
    # If both bounds converge, this is the exact insertion position.
    if int(highest) == int(lowest):
        return int(highest)
    return int((int(lowest) + int(highest)) / 2) + 1

@fragment
def render_unrated_card(
    film_id: str,
    title: str,
    year,
    watch_count,
    lb_rating,
    algo_score,
    button_key: str,
    show_details=True
):
    st.image(load_poster_bytes(film_id))
    if show_details:
        safe_year = int(year) if not pd.isna(year) else "?"
        safe_watch_count = int(watch_count) if not pd.isna(watch_count) else 0
        safe_lb_rating = float(lb_rating) if not pd.isna(lb_rating) else 0.0
        safe_algo_score = float(algo_score) if not pd.isna(algo_score) else 0.0
        st.write(f"**{title} ({safe_year}) [{film_id}])**")
        st.write(f"Watch Count: {safe_watch_count:,}")
        st.write(f"Letterboxd Rating: {safe_lb_rating}")
        st.write(f"Algo Score: {safe_algo_score:.3f}")
    if st.button('Rank', key=button_key, use_container_width=True):
        set_selected_film(film_id)
        st.rerun()

def get_review(film_id):
    diary_id = get_from_table('DIARY_ID_LOOKUP', film_id, 'DIARY_ID')
    reviews_df = exportfile_to_df('reviews.csv')
    reviews_df['FILM_ID'] = reviews_df['LETTERBOXD_URI'].apply(convert_uri_to_id)
    if diary_id not in reviews_df['FILM_ID'].unique():
        return ''
    review = reviews_df[reviews_df['FILM_ID']==diary_id]['REVIEW'].values[0]
    review = (
        reviews_df.loc[reviews_df["FILM_ID"] == diary_id, "REVIEW"]
        .iloc[0]
    )
    return review

def render_review(film_id, watch_date, tags):
    review = get_review(film_id).replace('\n', '<br>')
    review_html = f'<b>{os.getenv("LETTERBOXD_USER")} - {watch_date} [{", ".join(tags)}]:</b><br>'
    if review:
        review_html = review_html + f'"{review}"'
    st.html(f"""
        <style>
        .review-box {{
            height: 166px;
            overflow-y: scroll;
            padding: 12px;
            border: 1px solid #666;
            border-radius: 8px;
            line-height: 1.5;
        }}

        .review-box::-webkit-scrollbar {{
            width: 8px;
        }}

        .review-box::-webkit-scrollbar-thumb {{
            background: #666;
            border-radius: 6px;
        }}

        .review-box::-webkit-scrollbar-thumb:hover {{
            background: #999;
        }}
        </style>

        <div class="review-box">
            {review_html}
        </div>
        """)

if 'selected_film_id' not in st.session_state:
    st.session_state['selected_film_id'] = None

# st.write(st.session_state)

unrated_cards_df = unrated_diary_features_df.merge(
    eligible_watchlist_df[['FILM_ID', 'FILM_YEAR', 'FILM_WATCH_COUNT', 'FILM_RATING', 'FILM_RATING_SCALED']],
    how='left',
    on='FILM_ID'
)

unrated_expander = st.expander(
    'Unrated feature diary entries',
    expanded=not st.session_state['display_dash'],
)

with unrated_expander:
    options_col, expander_col = st.columns([1, 7])
    with options_col:
        unrated_features_sort = st.selectbox('Unrated Features Sort:', ['WATCH_DATE', 'ALGO_SCORE', 'FILM_YEAR', 'FILM_WATCH_COUNT', 'FILM_RATING', 'FILM_TITLE'])
        unrated_features_sort_order = st.toggle('Ascending', value=False)
    with expander_col:
        if len(unrated_cards_df) == 0:
            st.info('No unrated feature diary entries found.')
        else:
            col_count = min(10, len(unrated_cards_df))
            grid_cols = st.columns(col_count)
            row_df = unrated_cards_df.sort_values(unrated_features_sort, ascending=unrated_features_sort_order).head(col_count)
            for idx, row in enumerate(row_df.itertuples(index=False)):
                with grid_cols[idx]:
                    render_unrated_card(
                        film_id=row.FILM_ID,
                        title=row.FILM_TITLE,
                        year=row.FILM_YEAR,
                        watch_count=row.FILM_WATCH_COUNT,
                        lb_rating=row.FILM_RATING,
                        algo_score=row.ALGO_SCORE,
                        button_key=f"rank_unrated_{row.FILM_ID}",
                        show_details=False
                    )

if st.session_state['display_dash']:
    selected_film_id = st.session_state.get('selected_film_id')
    if selected_film_id:
        selected_record = eligible_watchlist_df[eligible_watchlist_df['FILM_ID']==selected_film_id].copy()
        col1, col2, col3, col4, col5 = st.columns([1.2, 1.2, 2.5, 3.5, 0.1])
        with col1:
            lowest_allowed_position = st.number_input('Lowest Position:', step=1, key='lowest_allowed_position')
        with col2:
            highest_allowed_position = st.number_input('Highest Position:', step=1, key='highest_allowed_position')
        # @st.cache_data(show_spinner=False)
        def compute_valid_df(lowest: int, highest: int) -> pd.DataFrame:
            tmp = eligible_watchlist_df[eligible_watchlist_df['FILM_POSITION'].notnull()]
            if int(lowest) == int(highest):
                return tmp.iloc[0:0]
            tmp = tmp[(tmp['FILM_POSITION'] <= lowest) & (tmp['FILM_POSITION'] >= highest)]
            return tmp.sort_values('FILM_POSITION', ascending=GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING).reset_index(drop=True)

        valid_df = compute_valid_df(
            st.session_state['lowest_allowed_position'],
            st.session_state['highest_allowed_position'],
        )
        is_single_position_selected = (
            (int(st.session_state['lowest_allowed_position']) - int(st.session_state['highest_allowed_position']) == 2)
            or (int(st.session_state['lowest_allowed_position']) == int(st.session_state['highest_allowed_position']))
        )
        proposed_position = get_proposed_position(
            highest=st.session_state['highest_allowed_position'],
            lowest=st.session_state['lowest_allowed_position'],
        )
        # st.write(selected_film_id)
        # st.write(valid_df)
        # st.write(selected_record)
        # st.write(selected_record.loc[:, (selected_record != 0).all()])

        with col1:
            if is_single_position_selected:
                if st.button('Submit Proposed Rating', use_container_width=True):
                    proposed_rating = float(selected_record['FILM_RATING_SCALED'].values[0])
                    upsert_local_override(
                        film_id=selected_film_id,
                        proposed_position=proposed_position,
                        proposed_rating_scaled=proposed_rating,
                        source='efr_app'
                    )
                    st.session_state['dfs']['local_overrides_df'] = get_local_overrides_df()
                    base_df = st.session_state['dfs'].get('eligible_watchlist_base_df', eligible_watchlist_df).copy()
                    st.session_state['dfs']['eligible_watchlist_df'] = apply_local_overrides(
                        base_df,
                        st.session_state['dfs']['local_overrides_df']
                    )
                    st.session_state['dfs']['unrated_diary_features'] = st.session_state['dfs']['unrated_diary_features'][
                        st.session_state['dfs']['unrated_diary_features']['FILM_ID'] != selected_film_id
                    ].copy()
                    st.success('Saved local proposed rating.')
                    st.rerun()
            else:
                st.caption('Narrow highest/lowest bounds until exactly one position remains.')

        with col3:
            selected_record.loc[:, 'FILM_POSITION'] = proposed_position
            selected_record.loc[:, 'FILM_RATING_SCALED'] = valid_df['FILM_RATING_SCALED'].mean()
            if np.isnan(valid_df['FILM_RATING_SCALED'].mean()):
                selected_record.loc[:, 'FILM_RATING_SCALED'] = eligible_watchlist_df[eligible_watchlist_df['FILM_POSITION'] == selected_record['FILM_POSITION'].values[0]]['FILM_RATING_SCALED'].values[0]
            st.write(' ')
            display_film_grid(selected_record)
        
        with col4:
            try:
                watch_date, tags = unrated_cards_df[unrated_cards_df['FILM_ID'] == selected_film_id][['WATCH_DATE', 'TAGS']].values.flatten().tolist()
                if type(tags) != list:
                    tags = tags.split(',')
                render_review(selected_film_id, watch_date, tags)
            except:
                print('No diary entry found for this film.')

selected_film_id = st.session_state.get('selected_film_id')
if selected_film_id and st.session_state['display_dash']:
    try:
        tag_columns = [x for x in selected_record.columns if selected_record[x].values[0] == 1.0]
        tag_columns = [x for x in tag_columns if x not in ranking_columns]
    except:
        tag_columns = []

    proposed_position = get_proposed_position(
        highest=st.session_state['highest_allowed_position'],
        lowest=st.session_state['lowest_allowed_position'],
    )

    filtered_sublist_lookup = {}
    unfiltered_sublist_lookup = {}
    filtered_ids_lookup = {}
    if 'sublist_stats' not in st.session_state:
        # st.success('starting new stats dict')
        st.session_state['sublist_stats'] = {'current': {}, 'previous': {}}
    else:
        st.session_state['sublist_stats']['previous'] = st.session_state['sublist_stats']['current'].copy()
        # st.success('updating previous stats with current stats')
    for rcol in ranking_columns + tag_columns:
        if rcol == 'RECENTLY_WATCHED':
            rcol_val = 1
        else:
            rcol_val = selected_record[rcol].values[0]
        if rcol_val:
            filtered_df = valid_df[valid_df[rcol] == rcol_val].sort_values('FILM_POSITION', ascending=GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING).reset_index(drop=True)
            full_df = eligible_watchlist_df[eligible_watchlist_df[rcol] == rcol_val].copy()
            full_df = full_df[full_df['FILM_POSITION'] > 0].sort_values('FILM_POSITION', ascending=GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING).reset_index(drop=True)
            if len(filtered_df) > 0 or len(full_df) > 0:
                label_text = format_sublist_label(rcol, rcol_val)
                filtered_sublist_lookup[label_text] = limit_cards_around_position(filtered_df, proposed_position)
                unfiltered_sublist_lookup[label_text] = limit_cards_around_position(full_df, proposed_position)
                filtered_ids_lookup[label_text] = set(filtered_df['FILM_ID'].tolist())
                st.session_state['sublist_stats']['current'][label_text] = f" ({len(filtered_df)}/{len(full_df)})"

    all_full_df = eligible_watchlist_df[eligible_watchlist_df['FILM_POSITION'] > 0].sort_values('FILM_POSITION', ascending=GLOBAL_FILM_POSITION_SORT_ORDER_ASCENDING).reset_index(drop=True)

    all_label = 'All Ranked Films'
    filtered_sublist_lookup[all_label] = limit_cards_around_position(valid_df, proposed_position)
    unfiltered_sublist_lookup[all_label] = limit_cards_around_position(all_full_df, proposed_position)
    all_films_lookup = limit_cards_around_position(all_full_df, center_position=st.session_state['lowest_allowed_position'])
    filtered_ids_lookup[all_label] = set(valid_df['FILM_ID'].tolist())
    st.session_state['sublist_stats']['current'][all_label] = f" ({len(valid_df)}/{len(all_full_df)})"
    sublist_options = list(filtered_sublist_lookup.keys())

    preferred_default = None
    director_options = [opt for opt in sublist_options if opt.startswith('Films Directed by ')]
    year_options = [opt for opt in sublist_options if opt.startswith('Films from the Year ')]
    if len(director_options) > 0:
        preferred_default = director_options[0]
    elif len(year_options) > 0:
        preferred_default = year_options[0]
    elif all_label in sublist_options:
        preferred_default = all_label
    else:
        preferred_default = sublist_options[0]
    
    def unformat_label_with_stats_(label_w_stats):
        return label_w_stats.split(' (')[0]

    sublist_options_fmt = [x+st.session_state['sublist_stats']['current'][x] for x in sublist_options]
    # st.write(st.session_state['sublist_stats'])
    # Persist sublist selection across reruns; only reset if option disappears.
    if 'sublist_choice' not in st.session_state:
        # st.error("'sublist_choice' not in st.session_state")
        st.session_state['sublist_choice'] = preferred_default+st.session_state['sublist_stats']['current'][preferred_default]
        # st.success(f"st.session_state['sublist_choice']={st.session_state['sublist_choice']}")
    elif unformat_label_with_stats_(st.session_state['sublist_choice']) not in sublist_options:
        # st.error(f"st.session_state['sublist_choice'] ({unformat_label_with_stats_(st.session_state['sublist_choice'])}) not in sublist_options ({sublist_options})")
        st.session_state['sublist_choice'] = preferred_default+st.session_state['sublist_stats']['current'][preferred_default]
        # st.success(f"st.session_state['sublist_choice']={st.session_state['sublist_choice']}")
    elif st.session_state['sublist_stats']['current'][unformat_label_with_stats_(st.session_state['sublist_choice'])] != st.session_state['sublist_stats']['previous'][unformat_label_with_stats_(st.session_state['sublist_choice'])]:
        # st.error(f"{st.session_state['sublist_stats']['current'][unformat_label_with_stats_(st.session_state['sublist_choice'])]}, {st.session_state['sublist_stats']['previous'][unformat_label_with_stats_(st.session_state['sublist_choice'])]}")
        st.session_state['sublist_choice'] = unformat_label_with_stats_(st.session_state['sublist_choice'])+st.session_state['sublist_stats']['current'][unformat_label_with_stats_(st.session_state['sublist_choice'])]
        # st.success(f"{st.session_state['sublist_stats']['current'][unformat_label_with_stats_(st.session_state['sublist_choice'])]}, {st.session_state['sublist_stats']['previous'][unformat_label_with_stats_(st.session_state['sublist_choice'])]}")
    # st.write(st.session_state['sublist_stats'])
    # st.write(f"st.session_state['sublist choice'] = {st.session_state['sublist_choice']}")
    # st.write(f"preferred_default = {preferred_default}")
    # st.write(f"sublist_options = {sublist_options}")
    # st.write(f"sublist_options_fmt = {sublist_options_fmt}")

    selected_sublist_fmt = st.selectbox(
        '',
        sublist_options_fmt,
        key='sublist_choice',
        label_visibility='collapsed'
    )
    selected_sublist = unformat_label_with_stats_(selected_sublist_fmt)
    # st.write(f"selected_sublist_fmt={selected_sublist_fmt} selected_sublist={selected_sublist}")
    # st.write(f"st.session_state['sublist_choice']={st.session_state['sublist_choice']}")
    # st.write(f"preferred_default = {preferred_default}")

    left_col, middle_col, right_col = st.columns(3)
    container_H = 600
    with left_col:
        left_container = st.container(height=container_H)
        with left_container:
            display_film_grid(filtered_sublist_lookup[selected_sublist])
    with middle_col:
        middle_container = st.container(height=container_H)
        with middle_container:
            display_film_grid_annotated(
                unfiltered_sublist_lookup[selected_sublist],
                candidate_film_id=selected_film_id,
                filtered_film_ids=filtered_ids_lookup[selected_sublist],
                proposed_position=proposed_position,
            )
            st.caption('Red divider separates in-range films (top) from out-of-range films (bottom).')
    with right_col:
        right_container = st.container(height=container_H)
        with right_container:
            display_film_grid_annotated(
                all_films_lookup,
                candidate_film_id=selected_film_id,
                filtered_film_ids=filtered_ids_lookup[all_label],
                proposed_position=proposed_position,
            )