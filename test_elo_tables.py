#!/usr/bin/env python3
"""
Test script to verify ELO database tables are created correctly.
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from watchlist_toolkit.elo.elo_utils import ELODatabaseManager, execute_statement
from watchlist_toolkit.data_prep.sqlite_utils import select_statement_to_df

def test_elo_tables():
    """Test that ELO tables are created correctly."""
    print("Testing ELO database tables...")
    
    try:
        # Create database manager
        db_manager = ELODatabaseManager()
        
        # Initialize tables
        print("Initializing ELO tables...")
        db_manager.initialize_elo_tables()
        
        # Check if tables exist
        print("Checking if tables exist...")
        
        # Check FILM_ELO_RATINGS table
        try:
            ratings_df = select_statement_to_df("SELECT * FROM FILM_ELO_RATINGS LIMIT 1")
            print("✓ FILM_ELO_RATINGS table exists")
        except Exception as e:
            print(f"✗ FILM_ELO_RATINGS table error: {e}")
            return False
        
        # Check ELO_COMPARISONS table
        try:
            comparisons_df = select_statement_to_df("SELECT * FROM ELO_COMPARISONS LIMIT 1")
            print("✓ ELO_COMPARISONS table exists")
        except Exception as e:
            print(f"✗ ELO_COMPARISONS table error: {e}")
            return False
        
        # Test inserting a sample record
        print("Testing sample record insertion...")
        try:
            execute_statement("""
                INSERT OR REPLACE INTO FILM_ELO_RATINGS (FILM_ID, ELO_RATING, GAMES_PLAYED, LAST_UPDATED)
                VALUES ('test_film_001', 1500.0, 0, CURRENT_TIMESTAMP)
            """)
            print("✓ Sample record inserted successfully")
            
            # Verify the record
            test_df = select_statement_to_df("SELECT * FROM FILM_ELO_RATINGS WHERE FILM_ID = 'test_film_001'")
            if len(test_df) > 0:
                print(f"✓ Sample record retrieved: ELO={test_df.iloc[0]['ELO_RATING']}")
            else:
                print("✗ Sample record not found")
                return False
                
        except Exception as e:
            print(f"✗ Sample record insertion failed: {e}")
            return False
        
        # Clean up test record
        execute_statement("DELETE FROM FILM_ELO_RATINGS WHERE FILM_ID = 'test_film_001'")
        print("✓ Test record cleaned up")
        
        print("✓ All ELO table tests passed!")
        return True
        
    except Exception as e:
        print(f"✗ ELO table test failed: {e}")
        return False

def test_film_data():
    """Test that film data can be loaded from PERSONAL_RANKING."""
    print("\nTesting film data loading...")
    
    try:
        # Test query to get rated films
        query = """
        SELECT COUNT(*) as count FROM PERSONAL_RANKING 
        WHERE FILM_POSITION IS NOT NULL
        """
        result = select_statement_to_df(query)
        
        if len(result) > 0:
            count = result.iloc[0]['count']
            print(f"✓ Found {count} rated films in PERSONAL_RANKING")
            
            if count > 0:
                # Test getting a sample film
                sample_query = """
                SELECT a.FILM_ID, b.FILM_TITLE, a.FILM_POSITION
                FROM PERSONAL_RANKING a
                LEFT JOIN FILM_TITLE b ON a.FILM_ID = b.FILM_ID
                WHERE a.FILM_POSITION IS NOT NULL
                ORDER BY a.FILM_POSITION
                LIMIT 1
                """
                sample_result = select_statement_to_df(sample_query)
                
                if len(sample_result) > 0:
                    film = sample_result.iloc[0]
                    print(f"✓ Sample film: {film['FILM_TITLE']} (Rank #{film['FILM_POSITION']})")
                else:
                    print("✗ No sample film found")
                    return False
            else:
                print("⚠ No rated films found - ELO system will have no films to work with")
        else:
            print("✗ Could not query PERSONAL_RANKING table")
            return False
            
        return True
        
    except Exception as e:
        print(f"✗ Film data test failed: {e}")
        return False

if __name__ == "__main__":
    print("Running ELO database tests...\n")
    
    tables_ok = test_elo_tables()
    data_ok = test_film_data()
    
    print(f"\n{'='*50}")
    if tables_ok and data_ok:
        print("✓ All tests passed! ELO system is ready to use.")
    else:
        print("✗ Some tests failed. Please check the errors above.")
    print(f"{'='*50}") 