import streamlit as st
import pandas as pd
import numpy as np
from PIL import Image
import os
from typing import List, Dict, Optional
from watchlist_toolkit.elo.elo_utils import ELORanking, FilmSelector, ELODatabaseManager, execute_statement
from watchlist_toolkit.data_prep.letterboxd_utils import desensitise_case
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df

# Page configuration
st.set_page_config(
    page_title="Film Ranking ELO",
    page_icon="🎬",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for better styling
st.markdown("""
<style>
    .film-card {
        border: 1px solid #ddd;
        border-radius: 10px;
        padding: 15px;
        margin: 10px 0;
        background-color: #f8f9fa;
    }
    .elo-rating {
        font-size: 24px;
        font-weight: bold;
        color: #1f77b4;
    }
    .film-title {
        font-size: 18px;
        font-weight: bold;
        margin-bottom: 5px;
    }
    .film-details {
        font-size: 14px;
        color: #666;
    }
    .comparison-container {
        border: 2px solid #e0e0e0;
        border-radius: 15px;
        padding: 20px;
        margin: 20px 0;
        background-color: #fafafa;
    }
    .winner-highlight {
        border: 3px solid #28a745;
        background-color: #d4edda;
    }
    .loser-highlight {
        border: 3px solid #dc3545;
        background-color: #f8d7da;
    }
</style>
""", unsafe_allow_html=True)

# Initialize session state
if 'elo_manager' not in st.session_state:
    st.session_state.elo_manager = None
if 'current_comparison' not in st.session_state:
    st.session_state.current_comparison = None
if 'comparison_history' not in st.session_state:
    st.session_state.comparison_history = []
if 'elo_ratings' not in st.session_state:
    st.session_state.elo_ratings = {}

def get_poster_path(film_id: str) -> str:
    """Get poster path for a film."""
    poster_dir = '..\\..\\db\\posters\\'
    poster_path = os.path.join(poster_dir, desensitise_case(film_id) + '.jpg')
    if not os.path.exists(poster_path):
        poster_path = os.path.join(poster_dir, 'f_00000.jpg')
    return poster_path

def initialize_elo_system():
    """Initialize the ELO system with live database connection."""
    if st.session_state.elo_manager is None:
        # Initialize with real database manager and ensure tables are created
        db_manager = ELODatabaseManager()
        db_manager.initialize_elo_tables()  # Ensure tables exist with new structure
        
        elo_system = ELORanking(k_factor=32)
        film_selector = FilmSelector(db_manager)
        
        # Store in session state
        st.session_state.elo_manager = {
            'elo_system': elo_system,
            'db_manager': db_manager,
            'film_selector': film_selector
        }
        
        # Load initial ELO ratings from database
        elo_ratings_df = db_manager.get_elo_ratings()
        if len(elo_ratings_df) > 0:
            for _, row in elo_ratings_df.iterrows():
                st.session_state.elo_ratings[row['FILM_ID']] = row['ELO_RATING']

def display_film_card(film: pd.Series, show_elo: bool = True, is_winner: bool = False, 
                     is_loser: bool = False) -> None:
    """Display a film card with poster and details."""
    card_class = "film-card"
    if is_winner:
        card_class += " winner-highlight"
    elif is_loser:
        card_class += " loser-highlight"
    
    st.markdown(f'<div class="{card_class}">', unsafe_allow_html=True)
    
    col1, col2 = st.columns([1, 2])
    
    with col1:
        poster_path = get_poster_path(film['FILM_ID'])
        st.image(poster_path, width=150)
    
    with col2:
        st.markdown(f'<div class="film-title">{film["FILM_TITLE"]} ({film["FILM_YEAR"]})</div>', 
                   unsafe_allow_html=True)
        
        if show_elo:
            elo_rating = st.session_state.elo_ratings.get(film['FILM_ID'], 1500.0)
            # Get games played directly from database
            games = st.session_state.elo_manager['db_manager'].get_film_elo_rating(film['FILM_ID'])
            # We need to get games played from the database - let's get it from the film data
            games_played = film.get('GAMES_PLAYED', 0) if 'GAMES_PLAYED' in film else 0
            st.markdown(f'<div class="elo-rating">ELO: {elo_rating:.0f}</div>', 
                       unsafe_allow_html=True)
            st.markdown(f'<div class="film-details">Games: {games_played}</div>', 
                       unsafe_allow_html=True)
        
        st.markdown(f'<div class="film-details">Genre: {film["FILM_GENRE"]}</div>', 
                   unsafe_allow_html=True)
        st.markdown(f'<div class="film-details">Runtime: {film["FILM_RUNTIME"]} min</div>', 
                   unsafe_allow_html=True)
        st.markdown(f'<div class="film-details">Current Rank: #{film["CURRENT_RANK"]}</div>', 
                   unsafe_allow_html=True)
        st.markdown(f'<div class="film-details">Letterboxd Rating: {film["FILM_RATING"]:.1f}</div>', 
                   unsafe_allow_html=True)
        st.markdown(f'<div class="film-details">Film ID: {film["FILM_ID"]}</div>', 
                   unsafe_allow_html=True)
    
    st.markdown('</div>', unsafe_allow_html=True)

def head_to_head_comparison():
    """Display head-to-head film comparison."""
    st.header("🎯 Head-to-Head Comparison")
    
    # Get film pair
    if st.button("🎲 Get New Film Pair", key="new_pair"):
        try:
            film_1, film_2 = st.session_state.elo_manager['film_selector'].select_head_to_head_pair()
            st.session_state.current_comparison = {
                'type': 'head_to_head',
                'films': [film_1, film_2],
                'winner': None
            }
            st.rerun()
        except Exception as e:
            st.error(f"Error selecting films: {e}")
            return
    
    if st.session_state.current_comparison and st.session_state.current_comparison['type'] == 'head_to_head':
        films = st.session_state.current_comparison['films']
        
        st.markdown('<div class="comparison-container">', unsafe_allow_html=True)
        st.subheader("Which film do you prefer?")
        
        col1, col2 = st.columns(2)
        
        with col1:
            display_film_card(films[0])
            if st.button("🏆 This Film Wins", key="film_a_wins", use_container_width=True):
                process_head_to_head_result(films[0]['FILM_ID'], films[1]['FILM_ID'], films[0]['FILM_ID'])
        
        with col2:
            display_film_card(films[1])
            if st.button("🏆 This Film Wins", key="film_b_wins", use_container_width=True):
                process_head_to_head_result(films[0]['FILM_ID'], films[1]['FILM_ID'], films[1]['FILM_ID'])
        
        st.markdown('</div>', unsafe_allow_html=True)
        
        # Draw option
        if st.button("🤝 It's a Tie", key="tie", use_container_width=True):
            process_head_to_head_result(films[0]['FILM_ID'], films[1]['FILM_ID'], "tie")

def group_ranking_comparison():
    """Display group ranking comparison."""
    st.header("📊 Group Ranking")
    
    # Group size selection
    group_size = st.selectbox("Number of films to rank:", [3, 4, 5], key="group_size")
    
    if st.button("🎲 Get New Film Group", key="new_group"):
        try:
            films = st.session_state.elo_manager['film_selector'].select_group_films(group_size=group_size)
            st.session_state.current_comparison = {
                'type': 'group_ranking',
                'films': films,
                'ranking': []
            }
            st.rerun()
        except Exception as e:
            st.error(f"Error selecting films: {e}")
            return
    
    if st.session_state.current_comparison and st.session_state.current_comparison['type'] == 'group_ranking':
        films = st.session_state.current_comparison['films']
        
        st.markdown('<div class="comparison-container">', unsafe_allow_html=True)
        st.subheader("Rank these films from best to worst:")
        
        # Display films
        for i, film in enumerate(films):
            col1, col2 = st.columns([1, 4])
            with col1:
                st.markdown(f"### #{i+1}")
            with col2:
                display_film_card(film, show_elo=False)
        
        st.markdown('</div>', unsafe_allow_html=True)
        
        # Ranking interface
        st.subheader("Your Ranking:")
        
        # Create ranking selection
        film_options = [f"{film['FILM_TITLE']} ({film['FILM_YEAR']})" for film in films]
        ranking = []
        
        for i in range(len(films)):
            selected = st.selectbox(
                f"Rank #{i+1} (Best):",
                [""] + film_options,
                key=f"rank_{i}",
                index=0
            )
            if selected:
                ranking.append(selected)
        
        # Remove duplicates and validate
        ranking = list(dict.fromkeys(ranking))  # Remove duplicates while preserving order
        
        if len(ranking) == len(films):
            if st.button("✅ Submit Ranking", key="submit_ranking", use_container_width=True):
                # Convert film titles back to IDs
                film_ids = []
                for title in ranking:
                    for film in films:
                        if f"{film['FILM_TITLE']} ({film['FILM_YEAR']})" == title:
                            film_ids.append(film['FILM_ID'])
                            break
                
                process_group_ranking_result([f['FILM_ID'] for f in films], film_ids)
        else:
            st.warning("Please rank all films uniquely.")

def process_head_to_head_result(film_1_id: str, film_2_id: str, winner_id: str):
    """Process head-to-head comparison result."""
    elo_system = st.session_state.elo_manager['elo_system']
    db_manager = st.session_state.elo_manager['db_manager']
    
    # Get current ratings
    rating_1 = db_manager.get_film_elo_rating(film_1_id)
    rating_2 = db_manager.get_film_elo_rating(film_2_id)
    
    # Determine result
    if winner_id == film_1_id:
        result_1 = 1.0
    elif winner_id == film_2_id:
        result_1 = 0.0
    else:
        result_1 = 0.5  # Tie
    
    # Update ratings
    new_rating_1, new_rating_2 = elo_system.update_ratings(rating_1, rating_2, result_1)
    
    # Update in session state
    st.session_state.elo_ratings[film_1_id] = new_rating_1
    st.session_state.elo_ratings[film_2_id] = new_rating_2
    
    # Record comparison with ELO ratings
    db_manager.record_comparison(
        film_1_id, film_2_id, winner_id, 'head_to_head',
        film_1_elo_before=rating_1, film_1_elo_after=new_rating_1,
        film_2_elo_before=rating_2, film_2_elo_after=new_rating_2
    )
    
    # Automatically generate a new film pair
    try:
        film_1, film_2 = st.session_state.elo_manager['film_selector'].select_head_to_head_pair()
        st.session_state.current_comparison = {
            'type': 'head_to_head',
            'films': [film_1, film_2],
            'winner': None
        }
        st.success("Comparison recorded! Here's your next pair:")
    except Exception as e:
        st.error(f"Comparison recorded, but error generating new pair: {e}")
        st.session_state.current_comparison = None
    
    st.rerun()

def process_group_ranking_result(film_ids: List[str], ranking: List[str]):
    """Process group ranking result."""
    elo_system = st.session_state.elo_manager['elo_system']
    db_manager = st.session_state.elo_manager['db_manager']
    
    # Get current ratings
    current_ratings = {}
    for film_id in film_ids:
        current_ratings[film_id] = db_manager.get_film_elo_rating(film_id)
    
    # Update ratings
    new_ratings = elo_system.update_group_ratings(current_ratings, ranking)
    
    # Update in session state
    for film_id, new_rating in new_ratings.items():
        st.session_state.elo_ratings[film_id] = new_rating
    
    # Record comparison (for group rankings, we'll record the first two films with their ELO changes)
    if len(film_ids) >= 2:
        winner_id = ranking[0]  # First in ranking is the winner
        film_1_id = film_ids[0]
        film_2_id = film_ids[1]
        
        # Get before and after ratings for the first two films
        film_1_elo_before = current_ratings.get(film_1_id, 1500.0)
        film_1_elo_after = new_ratings.get(film_1_id, 1500.0)
        film_2_elo_before = current_ratings.get(film_2_id, 1500.0)
        film_2_elo_after = new_ratings.get(film_2_id, 1500.0)
        
        db_manager.record_comparison(
            film_1_id, film_2_id, winner_id, 'group_ranking', len(film_ids),
            film_1_elo_before=film_1_elo_before, film_1_elo_after=film_1_elo_after,
            film_2_elo_before=film_2_elo_before, film_2_elo_after=film_2_elo_after
        )
    
    # Clear current comparison
    st.session_state.current_comparison = None
    
    st.success("Group ranking recorded! Ratings updated.")
    st.rerun()

def display_statistics():
    """Display ELO ranking statistics."""
    st.header("📈 ELO Statistics")
    
    if not st.session_state.elo_ratings:
        st.info("No comparisons made yet. Start comparing films to see statistics!")
        return
    
    # Calculate statistics
    ratings = list(st.session_state.elo_ratings.values())
    # Get total games from database
    db_manager = st.session_state.elo_manager['db_manager']
    elo_ratings_df = db_manager.get_elo_ratings()
    total_games = elo_ratings_df['GAMES_PLAYED'].sum() if len(elo_ratings_df) > 0 else 0
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Total Films Rated", len(st.session_state.elo_ratings))
    
    with col2:
        st.metric("Average ELO Rating", f"{np.mean(ratings):.0f}")
    
    with col3:
        st.metric("Highest ELO Rating", f"{max(ratings):.0f}")
    
    with col4:
        st.metric("Total Comparisons", total_games)
    
    # Top films by ELO rating
    st.subheader("🏆 Top Films by ELO Rating")
    
    # Get film data for display
    if st.session_state.elo_ratings:
        top_films = []
        for film_id, rating in st.session_state.elo_ratings.items():
            try:
                film_data = st.session_state.elo_manager['film_selector'].get_film_by_id(film_id)
                if film_data is not None:
                    top_films.append({
                        'FILM_ID': film_id,
                        'FILM_TITLE': film_data['FILM_TITLE'],
                        'FILM_YEAR': film_data['FILM_YEAR'],
                        'ELO_RATING': rating,
                        'GAMES_PLAYED': film_data.get('GAMES_PLAYED', 0),
                        'CURRENT_RANK': film_data['CURRENT_RANK']
                    })
            except:
                continue
        
        if top_films:
            top_films_df = pd.DataFrame(top_films)
            top_films_df = top_films_df.sort_values('ELO_RATING', ascending=False).head(10)
            
            for _, film in top_films_df.iterrows():
                col1, col2, col3, col4 = st.columns([1, 2, 1, 1])
                with col1:
                    st.markdown(f"**{film['ELO_RATING']:.0f}**")
                with col2:
                    st.write(f"{film['FILM_TITLE']} ({film['FILM_YEAR']})")
                with col3:
                    st.write(f"Rank: #{film['CURRENT_RANK']}")
                with col4:
                    st.write(f"Games: {film['GAMES_PLAYED']}")
    
    # Debug section
    st.subheader("🔍 Debug Information")
    
    # Show some sample films with their ELO ratings vs current rank
    if st.session_state.elo_ratings:
        debug_films = []
        for film_id, rating in list(st.session_state.elo_ratings.items())[:5]:  # First 5 films
            try:
                film_data = st.session_state.elo_manager['film_selector'].get_film_by_id(film_id)
                if film_data is not None:
                    debug_films.append({
                        'FILM_ID': film_id,
                        'FILM_TITLE': film_data['FILM_TITLE'],
                        'CURRENT_RANK': film_data['CURRENT_RANK'],
                        'ELO_RATING': rating,
                        'GAMES_PLAYED': film_data.get('GAMES_PLAYED', 0)
                    })
            except:
                continue
        
        if debug_films:
            debug_df = pd.DataFrame(debug_films)
            st.write("Sample films showing ELO vs Current Rank:")
            st.dataframe(debug_df[['FILM_TITLE', 'CURRENT_RANK', 'ELO_RATING', 'GAMES_PLAYED']])

def display_comparison_history():
    """Display recent comparison history."""
    st.header("📋 Recent Comparisons")
    
    # Show last 10 comparisons
    recent_comparisons = select_statement_to_df("SELECT * FROM ELO_COMPARISONS ORDER BY COMPARISON_DATE DESC LIMIT 10")
    st.write(recent_comparisons)
    
    for i, comparison in recent_comparisons.iterrows():
        try:
            film_1_data = st.session_state.elo_manager['film_selector'].get_film_by_id(comparison['FILM_1_ID'])
            film_2_data = st.session_state.elo_manager['film_selector'].get_film_by_id(comparison['FILM_2_ID'])

            if film_1_data is not None and film_2_data is not None:
                winner_name = ""
                if comparison['FILM_1_ID'] == comparison['WINNER_ID']:
                    winner_name = film_1_data['FILM_TITLE']
                elif comparison['WINNER_ID'] == comparison['FILM_2_ID']:
                    winner_name = film_2_data['FILM_TITLE']
                else:
                    winner_name = "Tie"
                
                # Show ELO changes if available
                elo_1_before = comparison.get('FILM_1_ELO_BEFORE')
                elo_1_after = comparison.get('FILM_1_ELO_AFTER')
                elo_2_before = comparison.get('FILM_2_ELO_BEFORE')
                elo_2_after = comparison.get('FILM_2_ELO_AFTER')
                
                if elo_1_before is not None and elo_1_after is not None:
                    elo_1_change = elo_1_after - elo_1_before
                    elo_2_change = elo_2_after - elo_2_before
                    
                    st.write(f"**{film_1_data['FILM_TITLE']}** ({elo_1_before:.0f} → {elo_1_after:.0f} {elo_1_change:+.0f}) vs **{film_2_data['FILM_TITLE']}** ({elo_2_before:.0f} → {elo_2_after:.0f} {elo_2_change:+.0f}) → **{winner_name}**")
                else:
                    st.write(f"**{film_1_data['FILM_TITLE']}** vs **{film_2_data['FILM_TITLE']}** → **{winner_name}**")
        except:
            st.write(f"Comparison {i+1}: {comparison['COMPARISON_TYPE']}")

def main():
    """Main application."""
    st.title("🎬 Film Ranking ELO System")
    st.markdown("Compare films to build your perfect ranking using ELO ratings!")
    
    # Initialize ELO system
    initialize_elo_system()
    
    # Sidebar navigation
    st.sidebar.title("Navigation")
    page = st.sidebar.selectbox(
        "Choose a mode:",
        ["Head-to-Head", "Group Ranking", "Statistics", "History"]
    )
    
    # Display appropriate page
    if page == "Head-to-Head":
        head_to_head_comparison()
    elif page == "Group Ranking":
        group_ranking_comparison()
    elif page == "Statistics":
        display_statistics()
    elif page == "History":
        display_comparison_history()
    
    # Sidebar info
    st.sidebar.markdown("---")
    st.sidebar.markdown("### About")
    st.sidebar.markdown("""
    This app uses the ELO rating system to help you rank your films.
    
    **How it works:**
    - Compare films head-to-head or in groups
    - ELO ratings adjust based on your choices
    - Films with similar ratings are paired together
    - More comparisons = more accurate rankings
    - Only works with films you've already rated
    
    **Features:**
    - ELO ratings seeded from your current rankings
    - Live database connection for persistent ratings
    - Smart film pairing based on ELO similarity
    """)
    
    # Reset button
    if st.sidebar.button("🔄 Reset All ELO Data"):
        # Clear database ELO ratings
        db_manager = st.session_state.elo_manager['db_manager']
        execute_statement("DELETE FROM FILM_ELO_RATINGS")
        execute_statement("DELETE FROM ELO_COMPARISONS")
        
        # Clear session state
        st.session_state.elo_ratings = {}
        st.session_state.comparison_history = []
        st.session_state.current_comparison = None
        
        # Reinitialize to reseed ratings
        st.session_state.elo_manager = None
        initialize_elo_system()
        
        st.success("All ELO data reset! Ratings will be reseeded from your current rankings.")
        st.rerun()

if __name__ == "__main__":
    main() 