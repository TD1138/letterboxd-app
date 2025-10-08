import streamlit as st
from streamlit_extras.bottom_container import bottom
import numpy as np
import pandas as pd
from PIL import Image
import os
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df
from watchlist_toolkit.data_prep.letterboxd_utils import desensitise_case
from watchlist_toolkit.utils.sql_loader import read_sql

# Load SQL files
all_film_titles_query = read_sql('all_film_titles_query')
all_features_query    = read_sql('all_features_query_efr')
keyword_query         = read_sql('keyword_query_efr')
top_actor_film_level_query = read_sql('top_actor_film_level_query')

st.set_page_config(layout="wide")

poster_dir = '..\\..\\db\\posters\\'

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

if 'dfs' not in st.session_state:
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
    st.session_state['dfs']['eligible_watchlist_df'] = eligible_watchlist_df
else:
    eligible_watchlist_df = st.session_state['dfs']['eligible_watchlist_df']
    all_film_titles = st.session_state['dfs']['all_film_titles']

film_position_max = int(eligible_watchlist_df['FILM_POSITION'].max())

if 'highest_allowed_position' not in st.session_state:
    st.session_state['highest_allowed_position'] = 1

if 'lowest_allowed_position' not in st.session_state:
    st.session_state['lowest_allowed_position'] = film_position_max

if 'display_dash' not in st.session_state:
    st.session_state['display_dash'] = False

def reset_dash():
    st.session_state['display_dash'] = False
    st.session_state['highest_allowed_position'] = 1
    st.session_state['lowest_allowed_position'] = film_position_max

def get_poster_path(film_id):
    poster_path = os.path.join(poster_dir, desensitise_case(film_id) + '.jpg')
    if not os.path.exists(poster_path):
        poster_path = os.path.join(poster_dir, 'f_00000.jpg')
    return poster_path

def film_card(film):
    col1, col2, col3, col4 = st.columns([0.2, 0.1, 0.1, 0.7])
    with col1:
        # st.write("**{}**".format(int(film['FILM_POSITION'])))
        st.markdown("""
                    <style>
                    .big-font {
                        font-size:40px !important;
                        text-align: center;
                    }
                    </style>
                    """, unsafe_allow_html=True)
        st.markdown('<p class="big-font"> {} </p>'.format(int(film['FILM_POSITION'])), unsafe_allow_html=True)
    with col2:
        poster_path = get_poster_path(film['FILM_ID'])
        st.image(poster_path, width=75)
    with col4:
        card_text1 = f"**{film['FILM_TITLE']} ({film['FILM_YEAR']})**"
        st.write(card_text1)
        card_text2 = f"Watch Count: {film['FILM_WATCH_COUNT']:,}"
        st.write(card_text2)
        card_text3 = f"Letterboxd Rating: {film['FILM_RATING']}"
        st.write(card_text3)
        card_text4 = f"My Rating: {film['FILM_RATING_SCALED']:.4}"
        st.write(card_text4)

def display_film_grid(films_df):
    for _, film in films_df.iterrows():
        film_card(film)

col1, col2, col3 = st.columns([2, 1, 3])
with col1:
    film_name_search = st.text_input('', on_change=reset_dash, placeholder='Enter Film Name:')
film_name_search_list = film_name_search.split(' ')
film_name_search_list = [''.join(ch for ch in x if ch.isalnum()) for x in film_name_search_list]
valid_titles = [x[0] for x in all_film_titles[['FILM_TITLE']].values]
valid_titles = [x[0] + ' (' + str(x[1]) + ') - ' + x[2] for x in all_film_titles.values]
for word in film_name_search_list:
    valid_titles = [x for x in valid_titles if word in ''.join(ch for ch in x if ch.isalnum()).lower()]

title_index = None
if len(valid_titles) == 0:
    st.write('No Valid Titles - please try again')
elif len(valid_titles) <= 20:
    st.session_state['display_dash'] = True
    if len(valid_titles) == 1:
        title_index = 0
elif len(film_name_search) > 0:
    with col2:
        st.write('')
        if st.checkbox('More than 20 titles - show all?'):
            st.session_state['display_dash'] = True

if st.session_state['display_dash']:
    with col3:
        selected_film = st.selectbox('', valid_titles, on_change=reset_dash, index=title_index, placeholder='Select Film:')
    if selected_film:
        selected_film_id = selected_film.split(' - ')[-1]
        selected_record = eligible_watchlist_df[eligible_watchlist_df['FILM_ID']==selected_film_id]
        with bottom():
            col1, col2 = st.columns([1,1])
            with col1:
                highest_allowed_position = st.number_input('Highest Position:', step=1, key='highest_allowed_position')
            with col2:
                lowest_allowed_position = st.number_input('Lowest Position:', step=1, key='lowest_allowed_position')
        valid_df = eligible_watchlist_df[eligible_watchlist_df['FILM_POSITION'].notnull()]
        valid_df = valid_df[(valid_df['FILM_POSITION'] < st.session_state['lowest_allowed_position']) & (valid_df['FILM_POSITION'] > st.session_state['highest_allowed_position'])]
        valid_df = valid_df.sort_values('FILM_POSITION')
        # st.write(selected_film_id)
        # st.write(valid_df)
        # st.write(selected_record)
        # st.write(selected_record.loc[:, (selected_record != 0).all()])


        col1, col2 = st.columns([0.5, 0.5])
        
        with col2:
            selected_record['FILM_POSITION'] = int((st.session_state['lowest_allowed_position'] + st.session_state['highest_allowed_position'])/2)+1
            selected_record['FILM_RATING_SCALED'] = valid_df['FILM_RATING_SCALED'].mean()
            if np.isnan(valid_df['FILM_RATING_SCALED'].mean()):
                selected_record['FILM_RATING_SCALED'] = eligible_watchlist_df[eligible_watchlist_df['FILM_POSITION'] == selected_record['FILM_POSITION'].values[0]]['FILM_RATING_SCALED'].values[0]
            display_film_grid(selected_record)

        with col1:
            try:
                tag_columns = [x for x in selected_record.columns if selected_record[x].values[0] == 1.0]
                tag_columns = [x for x in tag_columns if x not in ranking_columns]
            except:
                tag_columns = []
            for rcol in ranking_columns + tag_columns:
                if rcol == 'RECENTLY_WATCHED':
                    rcol_val = 1
                else:
                    rcol_val = selected_record[rcol].values[0]
                if rcol_val:
                    rcol_df = valid_df[valid_df[rcol]==rcol_val].sort_values('FILM_POSITION').reset_index(drop=True)
                    container = st.expander('**{}={}**'.format(rcol, rcol_val), expanded=False)
                    with container:
                        display_film_grid(rcol_df.tail(50))
            st.write('**All films:**')
            display_film_grid(valid_df.tail(50))
        