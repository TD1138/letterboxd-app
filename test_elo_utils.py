#!/usr/bin/env python3
"""
Simple test script for ELO utils functionality.
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from watchlist_toolkit.elo.elo_utils import ELORanking, ELOManager, create_elo_manager

def test_elo_ranking():
    """Test basic ELO ranking functionality."""
    print("Testing ELO ranking system...")
    
    # Test ELO ranking calculations
    elo = ELORanking(k_factor=32)
    
    # Test expected score calculation
    expected = elo.calculate_expected_score(1500, 1500)
    print(f"Expected score for equal ratings (1500 vs 1500): {expected:.3f}")
    assert abs(expected - 0.5) < 0.01, "Equal ratings should have 0.5 expected score"
    
    # Test rating updates
    rating_a, rating_b = elo.update_ratings(1500, 1500, 1.0)  # A wins
    print(f"After A wins: A={rating_a:.1f}, B={rating_b:.1f}")
    assert rating_a > 1500, "Winner should gain rating"
    assert rating_b < 1500, "Loser should lose rating"
    
    print("✓ Basic ELO ranking tests passed!")

def test_elo_manager():
    """Test ELO manager functionality."""
    print("\nTesting ELO manager...")
    
    try:
        # Create ELO manager
        manager = create_elo_manager(k_factor=32)
        print("✓ ELO manager created successfully")
        
        # Test statistics
        stats = manager.get_ranking_statistics()
        print(f"✓ Ranking statistics: {stats}")
        
        # Test film selection
        try:
            film_1, film_2 = manager.film_selector.select_head_to_head_pair()
            print(f"✓ Selected films: {film_1['FILM_TITLE']} vs {film_2['FILM_TITLE']}")
        except Exception as e:
            print(f"⚠ Film selection failed (expected if no films in database): {e}")
        
        print("✓ ELO manager tests completed!")
        
    except Exception as e:
        print(f"✗ ELO manager test failed: {e}")
        raise

if __name__ == "__main__":
    print("Running ELO utils tests...\n")
    
    test_elo_ranking()
    test_elo_manager()
    
    print("\n✓ All tests completed!") 