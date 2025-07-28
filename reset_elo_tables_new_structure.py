#!/usr/bin/env python3
"""
Script to reset ELO tables with new structure including ELO ratings tracking.
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from watchlist_toolkit.elo.elo_utils import execute_statement, select_statement_to_df
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df as sql_select

def reset_elo_tables_new_structure():
    """Reset ELO tables with new structure including ELO ratings tracking."""
    print("Resetting ELO tables with new structure...")
    
    try:
        # Drop existing tables
        execute_statement("DROP TABLE IF EXISTS FILM_ELO_RATINGS")
        execute_statement("DROP TABLE IF EXISTS ELO_COMPARISONS")
        print("✓ Dropped existing ELO tables")
        
        # Create new tables with updated structure
        elo_ratings_sql = """
        CREATE TABLE FILM_ELO_RATINGS (
            FILM_ID TEXT PRIMARY KEY,
            ELO_RATING REAL DEFAULT 1500,
            GAMES_PLAYED INTEGER DEFAULT 0,
            LAST_UPDATED TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        
        comparisons_sql = """
        CREATE TABLE ELO_COMPARISONS (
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
        print("✓ Created new ELO tables with ELO ratings tracking")
        
        # Get current rankings and seed ELO ratings
        rankings_query = """
        SELECT a.FILM_ID, a.FILM_POSITION, b.FILM_TITLE
        FROM PERSONAL_RANKING a
        LEFT JOIN FILM_TITLE b ON a.FILM_ID = b.FILM_ID
        WHERE a.FILM_POSITION IS NOT NULL
        ORDER BY a.FILM_POSITION
        """
        
        rankings_df = sql_select(rankings_query)
        print(f"✓ Found {len(rankings_df)} ranked films")
        
        if len(rankings_df) == 0:
            print("⚠ No ranked films found!")
            return
        
        # Calculate ELO ratings based on position
        max_position = rankings_df['FILM_POSITION'].max()
        min_position = rankings_df['FILM_POSITION'].min()
        
        print(f"Position range: {min_position} to {max_position}")
        
        # Seed ELO ratings
        seeded_count = 0
        for _, film in rankings_df.iterrows():
            film_id = film['FILM_ID']
            current_position = film['FILM_POSITION']
            
            # Calculate ELO rating based on position
            position_ratio = (max_position - current_position) / (max_position - min_position)
            elo_rating = 1200 + (position_ratio * 600)  # Range: 1200-1800
            
            # Insert into database
            insert_sql = f"""
            INSERT INTO FILM_ELO_RATINGS (FILM_ID, ELO_RATING, GAMES_PLAYED, LAST_UPDATED)
            VALUES ('{film_id}', {elo_rating}, 0, CURRENT_TIMESTAMP)
            """
            execute_statement(insert_sql)
            seeded_count += 1
            
            # Show some examples
            if current_position <= 5 or current_position >= max_position - 4:
                print(f"  {film['FILM_TITLE']} (Rank #{current_position}) → ELO {elo_rating:.0f}")
        
        print(f"✓ Seeded ELO ratings for {seeded_count} films")
        
        # Verify the new structure
        print("\nVerifying new table structure:")
        
        # Check FILM_ELO_RATINGS
        ratings_count = sql_select("SELECT COUNT(*) as count FROM FILM_ELO_RATINGS")
        print(f"  FILM_ELO_RATINGS: {ratings_count.iloc[0]['count']} records")
        
        # Check ELO_COMPARISONS structure
        comparisons_sample = sql_select("SELECT * FROM ELO_COMPARISONS LIMIT 1")
        print(f"  ELO_COMPARISONS: {len(comparisons_sample.columns)} columns")
        print(f"  ELO_COMPARISONS columns: {list(comparisons_sample.columns)}")
        
        print("\n✓ ELO tables reset successfully with new structure!")
        print("  - FILM_ELO_RATINGS: Tracks current ELO ratings and games played")
        print("  - ELO_COMPARISONS: Now includes ELO ratings before and after each comparison")
        
    except Exception as e:
        print(f"✗ Error resetting ELO tables: {e}")
        raise

if __name__ == "__main__":
    print("ELO Tables Reset Tool (New Structure)")
    print("=" * 50)
    
    # Ask for confirmation
    response = input("This will delete all existing ELO data and recreate tables with new structure. Continue? (y/N): ")
    if response.lower() == 'y':
        reset_elo_tables_new_structure()
    else:
        print("Reset cancelled.") 