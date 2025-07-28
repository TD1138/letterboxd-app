#!/usr/bin/env python3
"""
Script to reset ELO database and force reseeding of ratings.
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from watchlist_toolkit.elo.elo_utils import execute_statement, select_statement_to_df
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df as sql_select

def reset_elo_database():
    """Reset ELO database and force reseeding."""
    print("Resetting ELO database...")
    
    try:
        # Clear all ELO data
        execute_statement("DELETE FROM FILM_ELO_RATINGS")
        execute_statement("DELETE FROM ELO_COMPARISONS")
        print("✓ Cleared all ELO data")
        
        # Get current rankings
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
            # Better position (lower number) = higher ELO rating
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
        
        # Verify seeding
        verify_query = "SELECT COUNT(*) as count FROM FILM_ELO_RATINGS"
        verify_result = sql_select(verify_query)
        print(f"✓ Database now contains {verify_result.iloc[0]['count']} ELO ratings")
        
        # Show some sample ratings
        sample_query = """
        SELECT a.FILM_ID, b.FILM_TITLE, a.FILM_POSITION, c.ELO_RATING
        FROM PERSONAL_RANKING a
        LEFT JOIN FILM_TITLE b ON a.FILM_ID = b.FILM_ID
        LEFT JOIN FILM_ELO_RATINGS c ON a.FILM_ID = c.FILM_ID
        WHERE a.FILM_POSITION IS NOT NULL
        ORDER BY a.FILM_POSITION
        LIMIT 10
        """
        sample_result = sql_select(sample_query)
        
        print("\nSample seeded ratings:")
        for _, film in sample_result.iterrows():
            print(f"  {film['FILM_TITLE']} - Rank #{film['FILM_POSITION']} → ELO {film['ELO_RATING']:.0f}")
        
        print("\n✓ ELO database reset and reseeded successfully!")
        
    except Exception as e:
        print(f"✗ Error resetting ELO database: {e}")
        raise

if __name__ == "__main__":
    print("ELO Database Reset Tool")
    print("=" * 50)
    
    # Ask for confirmation
    response = input("This will delete all existing ELO data and reseed from current rankings. Continue? (y/N): ")
    if response.lower() == 'y':
        reset_elo_database()
    else:
        print("Reset cancelled.") 