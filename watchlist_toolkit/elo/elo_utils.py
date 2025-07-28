import numpy as np
import pandas as pd
import sqlite3
import os
from random import choice, randint, sample
from typing import List, Tuple, Dict, Optional
from datetime import datetime
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df, df_to_table
import dotenv
dotenv.load_dotenv(override=True)

def execute_statement(sql_statement: str) -> None:
    """
    Execute a SQL statement on the database.
    
    Args:
        sql_statement: SQL statement to execute
    """
    db_path = os.getenv('WORKING_DB')
    if not db_path:
        raise ValueError("WORKING_DB environment variable not set")
    
    db_conn = sqlite3.connect(db_path)
    try:
        db_conn.cursor().execute(sql_statement)
        db_conn.commit()
    except sqlite3.Error as error:
        print(f"Error executing statement: {error}")
    finally:
        db_conn.close()


class ELORanking:
    """
    ELO ranking system for film comparisons.
    """
    
    def __init__(self, k_factor: int = 32, initial_rating: int = 1500):
        """
        Initialize ELO ranking system.
        
        Args:
            k_factor: Maximum rating change per game (default: 32)
            initial_rating: Starting ELO rating for new films (default: 1500)
        """
        self.k_factor = k_factor
        self.initial_rating = initial_rating
    
    def calculate_expected_score(self, rating_a: float, rating_b: float) -> float:
        """
        Calculate expected score for player A against player B.
        
        Args:
            rating_a: ELO rating of player A
            rating_b: ELO rating of player B
            
        Returns:
            Expected score (0-1) for player A
        """
        return 1 / (1 + 10**((rating_b - rating_a) / 400))
    
    def update_ratings(self, rating_a: float, rating_b: float, result_a: float) -> Tuple[float, float]:
        """
        Update ELO ratings after a comparison.
        
        Args:
            rating_a: Current ELO rating of player A
            rating_b: Current ELO rating of player B
            result_a: Actual result for player A (1=win, 0.5=draw, 0=loss)
            
        Returns:
            Tuple of (new_rating_a, new_rating_b)
        """
        expected_a = self.calculate_expected_score(rating_a, rating_b)
        expected_b = self.calculate_expected_score(rating_b, rating_a)
        
        new_rating_a = rating_a + self.k_factor * (result_a - expected_a)
        new_rating_b = rating_b + self.k_factor * ((1 - result_a) - expected_b)
        
        return new_rating_a, new_rating_b
    
    def update_group_ratings(self, ratings: Dict[str, float], ranking: List[str]) -> Dict[str, float]:
        """
        Update ELO ratings for a group ranking.
        
        Args:
            ratings: Dictionary of film_id -> current ELO rating
            ranking: List of film_ids in order from best to worst
            
        Returns:
            Dictionary of film_id -> new ELO rating
        """
        n = len(ranking)
        new_ratings = ratings.copy()
        
        # Compare each film against every other film
        for i, film_a in enumerate(ranking):
            for j, film_b in enumerate(ranking):
                if i != j:
                    # Calculate result based on ranking positions
                    if i < j:  # film_a is ranked higher
                        result_a = 1.0
                    else:  # film_a is ranked lower
                        result_a = 0.0
                    
                    # Update ratings
                    new_rating_a, new_rating_b = self.update_ratings(
                        new_ratings[film_a], 
                        new_ratings[film_b], 
                        result_a
                    )
                    new_ratings[film_a] = new_rating_a
                    new_ratings[film_b] = new_rating_b
        
        return new_ratings


class ELODatabaseManager:
    """
    Manages ELO ratings and comparison history in the database.
    """
    
    def __init__(self, db_path: str = None):
        """
        Initialize database manager.
        
        Args:
            db_path: Path to SQLite database (uses default if None)
        """
        self.db_path = db_path
    
    def get_elo_ratings(self) -> pd.DataFrame:
        """
        Get all ELO ratings from database.
        
        Returns:
            DataFrame with FILM_ID, ELO_RATING, GAMES_PLAYED, LAST_UPDATED
        """
        query = "SELECT * FROM FILM_ELO_RATINGS"
        return select_statement_to_df(query)
    
    def get_film_elo_rating(self, film_id: str) -> float:
        """
        Get ELO rating for a specific film.
        
        Args:
            film_id: Film ID to look up
            
        Returns:
            ELO rating (default 1500 if not found)
        """
        query = f"SELECT ELO_RATING FROM FILM_ELO_RATINGS WHERE FILM_ID = '{film_id}'"
        result = select_statement_to_df(query)
        
        if result is not None and len(result) > 0:
            return float(result.iloc[0]['ELO_RATING'])
        else:
            return 1500.0
    
    def update_elo_rating(self, film_id: str, new_rating: float, increment_games: bool = True) -> None:
        """
        Update ELO rating for a film.
        
        Args:
            film_id: Film ID to update
            new_rating: New ELO rating
            increment_games: Whether to increment GAMES_PLAYED (default: True)
        """
        # Check if film exists in ELO table
        check_query = f"SELECT COUNT(*) as count FROM FILM_ELO_RATINGS WHERE FILM_ID = '{film_id}'"
        result = select_statement_to_df(check_query)
        
        if result.iloc[0]['count'] > 0:
            # Update existing record
            if increment_games:
                update_sql = f"""
                UPDATE FILM_ELO_RATINGS 
                SET ELO_RATING = {new_rating}, 
                    GAMES_PLAYED = GAMES_PLAYED + 1,
                    LAST_UPDATED = CURRENT_TIMESTAMP
                WHERE FILM_ID = '{film_id}'
                """
            else:
                update_sql = f"""
                UPDATE FILM_ELO_RATINGS 
                SET ELO_RATING = {new_rating}, 
                    LAST_UPDATED = CURRENT_TIMESTAMP
                WHERE FILM_ID = '{film_id}'
                """
        else:
            # Insert new record
            games_played = 1 if increment_games else 0
            update_sql = f"""
            INSERT INTO FILM_ELO_RATINGS (FILM_ID, ELO_RATING, GAMES_PLAYED, LAST_UPDATED)
            VALUES ('{film_id}', {new_rating}, {games_played}, CURRENT_TIMESTAMP)
            """
        
        execute_statement(update_sql)
    
    def initialize_elo_tables(self) -> None:
        """
        Create ELO-related tables if they don't exist.
        """
        # ELO ratings table
        elo_ratings_sql = """
        CREATE TABLE IF NOT EXISTS FILM_ELO_RATINGS (
            FILM_ID TEXT PRIMARY KEY,
            ELO_RATING REAL DEFAULT 1500,
            GAMES_PLAYED INTEGER DEFAULT 0,
            LAST_UPDATED TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        
        # Comparison history table with ELO tracking
        comparisons_sql = """
        CREATE TABLE IF NOT EXISTS ELO_COMPARISONS (
            COMPARISON_ID INTEGER PRIMARY KEY AUTOINCREMENT,
            FILM_1_ID TEXT,
            FILM_2_ID TEXT,
            WINNER_ID TEXT,
            COMPARISON_TYPE TEXT,
            GROUP_SIZE INTEGER DEFAULT 2,
            FILM_1_ELO_BEFORE REAL,
            FILM_1_ELO_AFTER REAL,
            FILM_2_ELO_BEFORE REAL,
            FILM_2_ELO_AFTER REAL,
            COMPARISON_DATE TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        
        execute_statement(elo_ratings_sql)
        execute_statement(comparisons_sql)
    
    def record_comparison(self, film_1_id: str, film_2_id: str, winner_id: str, 
                         comparison_type: str = 'head_to_head', group_size: int = 2,
                         film_1_elo_before: float = None, film_1_elo_after: float = None,
                         film_2_elo_before: float = None, film_2_elo_after: float = None) -> None:
        """
        Record a comparison in the database.
        
        Args:
            film_1_id: First film ID
            film_2_id: Second film ID
            winner_id: ID of the winning film
            comparison_type: Type of comparison ('head_to_head' or 'group_ranking')
            group_size: Number of films in comparison
            film_1_elo_before: ELO rating of film 1 before comparison
            film_1_elo_after: ELO rating of film 1 after comparison
            film_2_elo_before: ELO rating of film 2 before comparison
            film_2_elo_after: ELO rating of film 2 after comparison
        """
        # Handle NULL values for ELO ratings
        elo_1_before = "NULL" if film_1_elo_before is None else str(film_1_elo_before)
        elo_1_after = "NULL" if film_1_elo_after is None else str(film_1_elo_after)
        elo_2_before = "NULL" if film_2_elo_before is None else str(film_2_elo_before)
        elo_2_after = "NULL" if film_2_elo_after is None else str(film_2_elo_after)
        
        insert_sql = f"""
        INSERT INTO ELO_COMPARISONS (
            FILM_1_ID, FILM_2_ID, WINNER_ID, COMPARISON_TYPE, GROUP_SIZE, 
            FILM_1_ELO_BEFORE, FILM_1_ELO_AFTER, FILM_2_ELO_BEFORE, FILM_2_ELO_AFTER, COMPARISON_DATE
        )
        VALUES (
            '{film_1_id}', '{film_2_id}', '{winner_id}', '{comparison_type}', {group_size},
            {elo_1_before}, {elo_1_after}, {elo_2_before}, {elo_2_after}, CURRENT_TIMESTAMP
        )
        """
        execute_statement(insert_sql)
    
    def get_comparison_history(self, film_id: str = None, limit: int = 100) -> pd.DataFrame:
        """
        Get comparison history.
        
        Args:
            film_id: Optional film ID to filter by
            limit: Maximum number of records to return
            
        Returns:
            DataFrame with comparison history
        """
        if film_id:
            query = f"""
            SELECT * FROM ELO_COMPARISONS 
            WHERE FILM_1_ID = '{film_id}' OR FILM_2_ID = '{film_id}'
            ORDER BY COMPARISON_DATE DESC
            LIMIT {limit}
            """
        else:
            query = f"""
            SELECT * FROM ELO_COMPARISONS 
            ORDER BY COMPARISON_DATE DESC
            LIMIT {limit}
            """
        
        return select_statement_to_df(query)


class FilmSelector:
    """
    Handles intelligent film selection for comparisons.
    """
    
    def __init__(self, db_manager: ELODatabaseManager):
        """
        Initialize film selector.
        
        Args:
            db_manager: Database manager instance
        """
        self.db_manager = db_manager
        self._load_film_data()
    
    def _load_film_data(self) -> None:
        """
        Load film data from database - only rated films from PERSONAL_RANKING.
        """
        # Get only rated films from PERSONAL_RANKING table
        query = """
        SELECT 
            a.FILM_ID,
            b.FILM_TITLE,
            b.LETTERBOXD_URL,
            c.FILM_WATCH_COUNT,
            c.FILM_RATING,
            d.FILM_RATING_SCALED,
            a.FILM_POSITION,
            f.FILM_YEAR,
            g.FILM_GENRE,
            h.FILM_RUNTIME,
            a.FILM_POSITION as CURRENT_RANK
        FROM PERSONAL_RANKING a
        LEFT JOIN FILM_TITLE b ON a.FILM_ID = b.FILM_ID
        LEFT JOIN FILM_LETTERBOXD_STATS c ON a.FILM_ID = c.FILM_ID
        LEFT JOIN PERSONAL_RATING d ON a.FILM_ID = d.FILM_ID
        LEFT JOIN FILM_YEAR f ON a.FILM_ID = f.FILM_ID
        LEFT JOIN FILM_GENRE g ON a.FILM_ID = g.FILM_ID
        LEFT JOIN FILM_RUNTIME h ON a.FILM_ID = h.FILM_ID
        WHERE a.FILM_POSITION IS NOT NULL
        ORDER BY a.FILM_POSITION
        """
        
        self.film_data = select_statement_to_df(query)
        
        # Get ELO ratings
        elo_ratings = self.db_manager.get_elo_ratings()
        
        # Merge ELO ratings with film data
        self.film_data = self.film_data.merge(
            elo_ratings, 
            on='FILM_ID', 
            how='left'
        ).fillna({
            'ELO_RATING': 1500,
            'GAMES_PLAYED': 0
        })
        
        # Seed ELO ratings based on current position if not already set
        self._seed_elo_ratings()
    
    def _seed_elo_ratings(self) -> None:
        """
        Seed ELO ratings based on current position in PERSONAL_RANKING.
        Films with better positions (lower numbers) get higher ELO ratings.
        """
        if self.film_data is None or len(self.film_data) == 0:
            return
        
        # Calculate ELO ratings based on position
        # Use a range from 1200 to 1800, with better positions getting higher ratings
        max_position = self.film_data['CURRENT_RANK'].max()
        min_position = self.film_data['CURRENT_RANK'].min()
        
        print(f"Seeding ELO ratings for {len(self.film_data)} films (position range: {min_position} to {max_position})")
        
        seeded_count = 0
        for _, film in self.film_data.iterrows():
            film_id = film['FILM_ID']
            current_position = film['CURRENT_RANK']
            
            # Check if this film already has an ELO rating in the database
            existing_rating = self.db_manager.get_film_elo_rating(film_id)
            existing_games = 0
            
            # Get games played from database
            try:
                games_query = f"SELECT GAMES_PLAYED FROM FILM_ELO_RATINGS WHERE FILM_ID = '{film_id}'"
                games_result = select_statement_to_df(games_query)
                if len(games_result) > 0:
                    existing_games = games_result.iloc[0]['GAMES_PLAYED']
            except:
                existing_games = 0
            
            # Seed if no games have been played yet OR if ELO rating is still default (1500)
            if existing_games == 0 or existing_rating == 1500.0:
                # Calculate ELO rating based on position
                # Better position (lower number) = higher ELO rating
                position_ratio = (max_position - current_position) / (max_position - min_position)
                elo_rating = 1200 + (position_ratio * 600)  # Range: 1200-1800
                
                # Update the database manager (don't increment games when seeding)
                self.db_manager.update_elo_rating(film_id, elo_rating, increment_games=False)
                
                # Update the film data
                self.film_data.loc[self.film_data['FILM_ID'] == film_id, 'ELO_RATING'] = elo_rating
                self.film_data.loc[self.film_data['FILM_ID'] == film_id, 'GAMES_PLAYED'] = 0
                
                seeded_count += 1
                
                # Show some examples
                if current_position <= 5 or current_position >= max_position - 4:
                    print(f"  Seeded: {film['FILM_TITLE']} (Rank #{current_position}) → ELO {elo_rating:.0f}")
        
        print(f"Seeded ELO ratings for {seeded_count} films")
    
    def select_head_to_head_pair(self, elo_range: int = 100, min_games: int = 0) -> Tuple[pd.Series, pd.Series]:
        """
        Select two films for head-to-head comparison.
        
        Args:
            elo_range: Maximum ELO difference between films
            min_games: Minimum games played to consider
            
        Returns:
            Tuple of (film_1, film_2) as pandas Series
        """
        # Filter films by minimum games played
        eligible_films = self.film_data[self.film_data['GAMES_PLAYED'] >= min_games].copy()
        print(len(eligible_films))
        
        if eligible_films is None or len(eligible_films) < 2:
            # If not enough films with minimum games, use all films
            eligible_films = self.film_data.copy()
        
        # Select first film randomly
        film_1 = eligible_films.sample(n=1).iloc[0]
        
        # Find films within ELO range
        elo_min = film_1['ELO_RATING'] - elo_range
        elo_max = film_1['ELO_RATING'] + elo_range
        
        potential_opponents = eligible_films[
            (eligible_films['FILM_ID'] != film_1['FILM_ID']) &
            (eligible_films['ELO_RATING'] >= elo_min) &
            (eligible_films['ELO_RATING'] <= elo_max)
        ]
        
        if potential_opponents is None or len(potential_opponents) == 0:
            # If no films in range, select any other film
            print(f"No films in range for {film_1['FILM_TITLE']}")
            potential_opponents = eligible_films[eligible_films['FILM_ID'] != film_1['FILM_ID']]
        
        # Select second film, prioritizing those with fewer games
        potential_opponents = potential_opponents.sort_values('GAMES_PLAYED')
        film_2 = potential_opponents.head(min(5, len(potential_opponents))).sample(n=1).iloc[0]
        
        return film_1, film_2
    
    def select_group_films(self, group_size: int = 3, elo_range: int = 200, 
                          min_games: int = 0) -> List[pd.Series]:
        """
        Select films for group ranking comparison.
        
        Args:
            group_size: Number of films to select (3-5 recommended)
            elo_range: Maximum ELO difference between films
            min_games: Minimum games played to consider
            
        Returns:
            List of film Series objects
        """
        # Filter films by minimum games played
        eligible_films = self.film_data[self.film_data['GAMES_PLAYED'] >= min_games].copy()
        
        if eligible_films is None or len(eligible_films) < group_size:
            # If not enough films with minimum games, use all films
            eligible_films = self.film_data.copy()
        
        # Select a random film as anchor
        anchor_film = eligible_films.sample(n=1).iloc[0]
        
        # Find films within ELO range
        elo_min = anchor_film['ELO_RATING'] - elo_range
        elo_max = anchor_film['ELO_RATING'] + elo_range
        
        potential_films = eligible_films[
            (eligible_films['FILM_ID'] != anchor_film['FILM_ID']) &
            (eligible_films['ELO_RATING'] >= elo_min) &
            (eligible_films['ELO_RATING'] <= elo_max)
        ]
        
        if potential_films is None or len(potential_films) < group_size - 1:
            # If not enough films in range, expand selection
            potential_films = eligible_films[eligible_films['FILM_ID'] != anchor_film['FILM_ID']]
        
        # Select additional films, prioritizing variety and fewer games
        selected_films = [anchor_film]
        
        # Sort by games played and add variety
        potential_films = potential_films.sort_values('GAMES_PLAYED')
        
        for i in range(min(group_size - 1, len(potential_films))):
            # Take from top 10 to add some randomness while prioritizing fewer games
            top_candidates = potential_films.head(min(10, len(potential_films)))
            selected_film = top_candidates.sample(n=1).iloc[0]
            selected_films.append(selected_film)
            
            # Remove selected film from potential candidates
            potential_films = potential_films[potential_films['FILM_ID'] != selected_film['FILM_ID']]
        
        return selected_films
    
    def get_film_by_id(self, film_id: str) -> Optional[pd.Series]:
        """
        Get film data by ID.
        
        Args:
            film_id: Film ID to look up
            
        Returns:
            Film data as pandas Series, or None if not found
        """
        film = self.film_data[self.film_data['FILM_ID'] == film_id]
        return film.iloc[0] if len(film) > 0 else None


class ELOManager:
    """
    Main manager class that coordinates ELO operations.
    """
    
    def __init__(self, k_factor: int = 32):
        """
        Initialize ELO manager.
        
        Args:
            k_factor: ELO K-factor for rating updates
        """
        self.elo_system = ELORanking(k_factor=k_factor)
        self.db_manager = ELODatabaseManager()
        self.film_selector = FilmSelector(self.db_manager)
        
            
    def process_head_to_head_comparison(self, film_1_id: str, film_2_id: str, winner_id: str) -> Dict[str, float]:
        """
        Process a head-to-head comparison and update ratings.
        
        Args:
            film_1_id: First film ID
            film_2_id: Second film ID
            winner_id: ID of the winning film
            
        Returns:
            Dictionary of film_id -> new ELO rating
        """
        # Get current ratings
        rating_1 = self.db_manager.get_film_elo_rating(film_1_id)
        rating_2 = self.db_manager.get_film_elo_rating(film_2_id)
        
        # Determine result
        if winner_id == film_1_id:
            result_1 = 1.0
        elif winner_id == film_2_id:
            result_1 = 0.0
        else:
            result_1 = 0.5  # Draw
        
        # Update ratings
        new_rating_1, new_rating_2 = self.elo_system.update_ratings(rating_1, rating_2, result_1)
        
        # Save to database
        self.db_manager.update_elo_rating(film_1_id, new_rating_1)
        self.db_manager.update_elo_rating(film_2_id, new_rating_2)
        
        # Record comparison with ELO ratings
        self.db_manager.record_comparison(
            film_1_id, film_2_id, winner_id, 'head_to_head',
            film_1_elo_before=rating_1, film_1_elo_after=new_rating_1,
            film_2_elo_before=rating_2, film_2_elo_after=new_rating_2
        )
        
        return {film_1_id: new_rating_1, film_2_id: new_rating_2}
    
    def process_group_ranking(self, film_ids: List[str], ranking: List[str]) -> Dict[str, float]:
        """
        Process a group ranking and update ratings.
        
        Args:
            film_ids: List of film IDs in the comparison
            ranking: List of film IDs in order from best to worst
            
        Returns:
            Dictionary of film_id -> new ELO rating
        """
        # Get current ratings
        current_ratings = {}
        for film_id in film_ids:
            current_ratings[film_id] = self.db_manager.get_film_elo_rating(film_id)
        
        # Update ratings
        new_ratings = self.elo_system.update_group_ratings(current_ratings, ranking)
        
        # Save to database
        for film_id, new_rating in new_ratings.items():
            self.db_manager.update_elo_rating(film_id, new_rating)
        
        # Record comparison (record first two films as representative with ELO ratings)
        if len(film_ids) >= 2:
            winner_id = ranking[0]  # First in ranking is the winner
            film_1_id = film_ids[0]
            film_2_id = film_ids[1]
            
            # Get before and after ratings for the first two films
            film_1_elo_before = current_ratings.get(film_1_id, 1500.0)
            film_1_elo_after = new_ratings.get(film_1_id, 1500.0)
            film_2_elo_before = current_ratings.get(film_2_id, 1500.0)
            film_2_elo_after = new_ratings.get(film_2_id, 1500.0)
            
            self.db_manager.record_comparison(
                film_1_id, film_2_id, winner_id, 'group_ranking', len(film_ids),
                film_1_elo_before=film_1_elo_before, film_1_elo_after=film_1_elo_after,
                film_2_elo_before=film_2_elo_before, film_2_elo_after=film_2_elo_after
            )
        
        return new_ratings
    
    def get_ranking_statistics(self) -> Dict:
        """
        Get statistics about the current ELO rankings.
        
        Returns:
            Dictionary with ranking statistics
        """
        elo_ratings = self.db_manager.get_elo_ratings()
        
        if len(elo_ratings) == 0:
            return {
                'total_films': 0,
                'avg_rating': 1500,
                'min_rating': 1500,
                'max_rating': 1500,
                'total_games': 0
            }
        
        return {
            'total_films': len(elo_ratings),
            'avg_rating': elo_ratings['ELO_RATING'].mean(),
            'min_rating': elo_ratings['ELO_RATING'].min(),
            'max_rating': elo_ratings['ELO_RATING'].max(),
            'total_games': elo_ratings['GAMES_PLAYED'].sum()
        }
    
    def export_updated_rankings(self) -> pd.DataFrame:
        """
        Export updated rankings based on ELO ratings.
        
        Returns:
            DataFrame with film_id and new ranking position
        """
        elo_ratings = self.db_manager.get_elo_ratings()
        
        if len(elo_ratings) == 0:
            return pd.DataFrame(columns=['FILM_ID', 'FILM_POSITION'])
        
        # Sort by ELO rating (descending) and assign positions
        elo_ratings = elo_ratings.sort_values('ELO_RATING', ascending=False)
        elo_ratings['FILM_POSITION'] = range(1, len(elo_ratings) + 1)
        
        return elo_ratings[['FILM_ID', 'FILM_POSITION']]


# Utility functions for easy access
def create_elo_manager(k_factor: int = 32) -> ELOManager:
    """
    Create and return an ELO manager instance.
    
    Args:
        k_factor: ELO K-factor for rating updates
        
    Returns:
        ELOManager instance
    """
    return ELOManager(k_factor=k_factor)


def get_random_film_pair() -> Tuple[pd.Series, pd.Series]:
    """
    Get a random pair of films for comparison (legacy function for compatibility).
    
    Returns:
        Tuple of (film_1, film_2) as pandas Series
    """
    manager = create_elo_manager()
    return manager.film_selector.select_head_to_head_pair()

