import time
import psutil
import gc
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import plotly.express as px
import yaml
import streamlit as st
from streamlit_extras.dataframe_explorer import dataframe_explorer
import altair as alt
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df
import functools
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class TimingAnalyzer:
    """Enhanced timing analyzer for Streamlit app performance"""
    
    def __init__(self):
        self.timings = {}
        self.memory_usage = {}
        self.start_time = time.time()
        
    def start_timer(self, operation_name):
        """Start timing an operation"""
        self.timings[operation_name] = {
            'start': time.time(),
            'memory_start': psutil.Process().memory_info().rss / 1024 / 1024  # MB
        }
        
    def end_timer(self, operation_name):
        """End timing an operation and record results"""
        if operation_name in self.timings:
            end_time = time.time()
            memory_end = psutil.Process().memory_info().rss / 1024 / 1024  # MB
            
            self.timings[operation_name].update({
                'end': end_time,
                'duration': end_time - self.timings[operation_name]['start'],
                'memory_end': memory_end,
                'memory_delta': memory_end - self.timings[operation_name]['memory_start']
            })
            
            logger.info(f"{operation_name}: {self.timings[operation_name]['duration']:.3f}s "
                       f"(Memory: {self.timings[operation_name]['memory_delta']:+.1f}MB)")
    
    def get_summary(self):
        """Get timing summary"""
        summary = {}
        for op, data in self.timings.items():
            if 'duration' in data:
                summary[op] = {
                    'duration': data['duration'],
                    'memory_delta': data.get('memory_delta', 0),
                    'percentage': (data['duration'] / (time.time() - self.start_time)) * 100
                }
        return summary

# Global timing analyzer
if 'timing_analyzer' not in st.session_state:
    st.session_state.timing_analyzer = TimingAnalyzer()

def timing_decorator(operation_name):
    """Decorator for timing functions"""
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            st.session_state.timing_analyzer.start_timer(operation_name)
            try:
                result = func(*args, **kwargs)
                return result
            finally:
                st.session_state.timing_analyzer.end_timer(operation_name)
        return wrapper
    return decorator

# Cached data loading functions
@st.cache_data(ttl=3600)  # Cache for 1 hour
def load_precomputed_queries():
    """Load precomputed queries with timing"""
    st.session_state.timing_analyzer.start_timer('load_precomputed_queries')
    
    precomputed_queries_file = '../data_prep/precompute_queries.yaml'
    with open(precomputed_queries_file, 'r') as file:
        queries = yaml.safe_load(file)
    
    st.session_state.timing_analyzer.end_timer('load_precomputed_queries')
    return queries

@st.cache_data(ttl=3600)
def load_dataframe(table_name):
    """Load individual dataframe with timing"""
    operation_name = f'load_df_{table_name}'
    st.session_state.timing_analyzer.start_timer(operation_name)
    
    df = select_statement_to_df(f'SELECT * FROM {table_name}')
    
    st.session_state.timing_analyzer.end_timer(operation_name)
    return df

@st.cache_data(ttl=3600)
def process_shap_values(watchlist_df, algo_features_df):
    """Process SHAP values with timing"""
    st.session_state.timing_analyzer.start_timer('process_shap_values')
    
    shap_df = watchlist_df[['FILM_ID', 'FILM_TITLE', 'ALGO_SCORE']].merge(
        select_statement_to_df('SELECT * FROM FILM_SHAP_VALUES'), 
        how='left', on='FILM_ID'
    )
    shap_df2 = shap_df.drop(['FILM_ID', 'FILM_TITLE', 'ALGO_SCORE'], axis=1)
    shap_df2.insert(0, 'FILM_ID', watchlist_df['FILM_ID'])
    shap_df2.insert(1, 'FILM_TITLE', watchlist_df['FILM_TITLE'])
    shap_df2 = shap_df2.sort_values('PREDICTION', ascending=False)
    
    st.session_state.timing_analyzer.end_timer('process_shap_values')
    return shap_df2

@st.cache_data(ttl=3600)
def create_charts(watched_feature_stats_df, me_vs_lb_df, actor_completion_df, 
                 year_completion_df, genre_completion_df, actor_debut_df, 
                 actor_sparklines_df):
    """Create all charts with timing"""
    st.session_state.timing_analyzer.start_timer('create_charts')
    
    charts = {}
    
    # Basic charts
    charts['ratings_basic_hist'] = px.bar(
        watched_feature_stats_df[['FILM_RATING_BASIC', 'FILM_ID']]
        .groupby('FILM_RATING_BASIC').count().reset_index(), 
        x="FILM_RATING_BASIC", y='FILM_ID'
    )
    
    charts['ratings_hist'] = px.histogram(
        watched_feature_stats_df, x="FILM_RATING_SCALED", 
        nbins=10, range_x=(0,5)
    )
    
    # Genre scatter
    genre_agg = watched_feature_stats_df.groupby('FILM_GENRE').agg({
        'FILM_RATING_SCALED': 'mean', 'FILM_ID': 'count'
    }).reset_index()
    genre_agg.columns = ['Genre', 'Rating_mean', 'Films_watched']
    charts['genre_agg_scatter'] = px.scatter(
        genre_agg, x='Films_watched', y='Rating_mean', 
        hover_name='Genre', size_max=30, template="plotly_dark"
    )
    
    # Me vs Letterboxd scatter
    charts['me_vs_lb_df_scatter'] = px.scatter(
        me_vs_lb_df, x='FILM_RATING_SCALED', y='LETTERBOXD_RATING', 
        hover_name='FILM_TITLE', size_max=30, template="plotly_dark", color='VARIANCE'
    )
    
    # Actor charts
    charts['actor_days_since_debut_altchart'] = alt.Chart(actor_debut_df).mark_line().encode(
        x='DAYS_SINCE_DEBUT', y='FILM_NUMBER', color='ACTOR_NAME'
    )
    
    charts['actor_age_in_days_altchart'] = alt.Chart(actor_debut_df).mark_line().encode(
        x='AGE_IN_DAYS', y='FILM_NUMBER', color='ACTOR_NAME'
    )
    
    charts['actor_letterboxd_days_altchart'] = alt.Chart(actor_sparklines_df).mark_line().encode(
        x='LETTERBOXD_DAYS', y='CUMULATIVE_FILMS', color='ACTOR_NAME'
    )
    
    # Actor completion charts
    actor_watched_bar = px.bar(
        actor_completion_df.head(50), x='ACTOR_NAME', y='PERCENT_WATCHED'
    )
    actor_watched_bar.update_layout(xaxis={'categoryorder': 'total descending'})
    charts['actor_watched_bar'] = actor_watched_bar
    
    actor_rated_bar = px.bar(
        actor_completion_df[actor_completion_df['PERCENT_RATED'] > 0]
        .sort_values('PERCENT_RATED', ascending=False).head(50), 
        x='ACTOR_NAME', y='PERCENT_RATED'
    )
    actor_rated_bar.update_layout(xaxis={'categoryorder': 'total descending'})
    charts['actor_rated_bar'] = actor_rated_bar
    
    charts['actor_hist'] = px.histogram(
        actor_completion_df, x="PERCENT_WATCHED", nbins=8, range_x=(0,1.05)
    )
    
    # Year and genre charts
    charts['year_scatter'] = px.scatter(
        year_completion_df, x='FILMS_WATCHED', y='PERCENT_WATCHED', 
        hover_name='FILM_YEAR', color='FILM_YEAR', size_max=30, template="plotly_dark"
    )
    
    genre_bar = px.bar(genre_completion_df, x='FILM_GENRE', y='PERCENT_WATCHED')
    genre_bar.update_layout(xaxis={'categoryorder': 'total descending'})
    charts['genre_bar'] = genre_bar
    
    charts['genre_scatter'] = px.scatter(
        genre_completion_df, x='FILMS_WATCHED', y='PERCENT_WATCHED', 
        hover_name='FILM_GENRE', template="plotly_dark"
    )
    
    st.session_state.timing_analyzer.end_timer('create_charts')
    return charts

def display_timing_summary():
    """Display timing summary in Streamlit"""
    if hasattr(st.session_state, 'timing_analyzer'):
        summary = st.session_state.timing_analyzer.get_summary()
        
        if summary:
            st.subheader("Performance Analysis")
            
            # Create timing dataframe
            timing_df = pd.DataFrame.from_dict(summary, orient='index')
            timing_df = timing_df.sort_values('duration', ascending=False)
            
            # Display top operations
            st.write("**Top 10 Operations by Duration:**")
            st.dataframe(timing_df.head(10)[['duration', 'percentage', 'memory_delta']])
            
            # Memory analysis
            total_memory_delta = timing_df['memory_delta'].sum()
            st.write(f"**Total Memory Change:** {total_memory_delta:+.1f}MB")
            
            # Performance recommendations
            st.write("**Performance Recommendations:**")
            slow_operations = timing_df[timing_df['duration'] > 1.0]
            if not slow_operations.empty:
                st.write("⚠️ **Slow Operations (>1s):**")
                for op, data in slow_operations.iterrows():
                    st.write(f"- {op}: {data['duration']:.2f}s")
            
            # Export timing data
            if st.button("Export Timing Data"):
                timing_df.to_csv("enhanced_timing_analysis.csv")
                st.success("Timing data exported to enhanced_timing_analysis.csv")

# Main app initialization with enhanced timing
def initialize_app():
    """Initialize the app with enhanced timing"""
    st.session_state.timing_analyzer.start_timer('app_initialization')
    
    if 'dfs' not in st.session_state:
        st.session_state.timing_analyzer.start_timer('initial_data_load')
        
        # Load queries
        queries = load_precomputed_queries()
        
        # Load dataframes with individual timing
        dfs = {}
        for q in queries:
            table_name = 'precomputed_' + q.replace('_query', '')
            df = load_dataframe(table_name)
            df_name = q.replace('_query', '')
            
            # Process specific dataframes
            if df_name == 'watchlist':
                algo_features_df = load_dataframe('FILM_ALGO_SCORE')
                df = df.merge(algo_features_df[['FILM_ID', 'ALGO_SCORE']], 
                            how='left', on='FILM_ID')
                dfs['algo_features'] = algo_features_df
            elif df_name == 'all_films':
                df = df.sort_values('FILM_WATCH_COUNT', ascending=False).reset_index(drop=True)
            elif df_name == 'diary_agg':
                df['WATCH_DATE'] = pd.to_datetime(df['WATCH_DATE'])
                date_range = pd.date_range(start=df['WATCH_DATE'].min(), 
                                         end=df['WATCH_DATE'].max())
                df2 = df.set_index('WATCH_DATE').reindex(date_range).fillna(0).rename_axis('WATCH_DATE').reset_index()
                df2['MOVIE_COUNT_ROLLING_7'] = df2['MOVIE_COUNT'].rolling(window=7).mean()
                df2['MOVIE_COUNT_ROLLING_28'] = df2['MOVIE_COUNT'].rolling(window=28).mean()
                df2['MOVIE_RATING_ROLLING_7'] = df2['MOVIE_RATING'].rolling(window=7).mean()
                df2['MOVIE_RATING_ROLLING_28'] = df2['MOVIE_RATING'].rolling(window=28).mean()
                df = df2
            
            dfs[df_name] = df
        
        # Process SHAP values
        shap_df2 = process_shap_values(dfs['watchlist'], dfs['algo_features'])
        dfs['shap'] = shap_df2
        
        # Process me vs letterboxd
        me_vs_lb_df = dfs['watched_feature_stats'][['FILM_ID', 'FILM_TITLE', 'LETTERBOXD_RATING', 'FILM_RATING_SCALED']].dropna(axis=0, subset=['LETTERBOXD_RATING', 'FILM_RATING_SCALED'])
        me_vs_lb_df['VARIANCE'] = me_vs_lb_df['FILM_RATING_SCALED'] - me_vs_lb_df['LETTERBOXD_RATING']
        me_vs_lb_df['ABSOLUTE_VARIANCE'] = abs(me_vs_lb_df['VARIANCE'])
        dfs['me_vs_lb'] = me_vs_lb_df
        
        # Process ranked features
        algo_features_df = dfs['algo_features']
        non_features = ['FILM_TOP_250', 'FILM_WATCH_COUNT', 'FILM_RATING', 'LIKES_PER_WATCH', 
                       'FANS_PER_WATCH', 'FILM_RUNTIME', 'DIRECTOR_MEAN_RATING', 'DIRECTOR_TOTAL_FILMS', 
                       'DIRECTOR_PERCENT_WATCHED', 'I_VS_LB']
        all_features = algo_features_df.columns
        keep_features = [x for x in all_features if x not in non_features]
        algo_features_df['IN_LETTERBOXD_TOP_250'] = np.where(algo_features_df['FILM_TOP_250']<251, 1, 0)
        algo_features_df = algo_features_df[keep_features]
        dfs['ranked'] = algo_features_df
        
        st.session_state['dfs'] = dfs
        st.session_state.timing_analyzer.end_timer('initial_data_load')
    
    if 'charts' not in st.session_state:
        st.session_state.timing_analyzer.start_timer('chart_creation')
        charts = create_charts(
            st.session_state['dfs']['watched_feature_stats'],
            st.session_state['dfs']['me_vs_lb'],
            st.session_state['dfs']['actor_completion'],
            st.session_state['dfs']['year_completion'],
            st.session_state['dfs']['genre_completion'],
            st.session_state['dfs']['actor_debut'],
            st.session_state['dfs']['actor_sparklines']
        )
        st.session_state['charts'] = charts
        st.session_state.timing_analyzer.end_timer('chart_creation')
    
    st.session_state.timing_analyzer.end_timer('app_initialization')

# Performance monitoring sidebar
def performance_sidebar():
    """Add performance monitoring to sidebar"""
    with st.sidebar:
        st.header("Performance Monitor")
        
        if st.button("Show Timing Analysis"):
            display_timing_summary()
        
        if st.button("Clear Cache"):
            st.cache_data.clear()
            st.cache_resource.clear()
            st.success("Cache cleared!")
        
        if st.button("Garbage Collect"):
            gc.collect()
            st.success("Garbage collection completed!")
        
        # Memory usage display
        memory_mb = psutil.Process().memory_info().rss / 1024 / 1024
        st.metric("Memory Usage", f"{memory_mb:.1f} MB")

if __name__ == "__main__":
    st.set_page_config(layout="wide")
    
    # Initialize app with timing
    initialize_app()
    
    # Add performance monitoring
    performance_sidebar()
    
    # Continue with the rest of the app...
    # (The existing app code would go here) 