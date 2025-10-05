# Letterboxd Streamlit App Optimization Plan

## Executive Summary

Based on the timing analysis of the Letterboxd Streamlit app, this document outlines specific optimizations to improve performance, reduce memory usage, and enhance user experience.

## Current Performance Issues

### 1. **Initial Data Load (18-20 seconds)**
- **Problem**: Loading all precomputed queries and dataframes on app startup
- **Impact**: Poor user experience, high memory usage
- **Location**: Lines 18-50 in `LetterboxdApp.py`

### 2. **SHAP Values Processing (2-3 seconds)**
- **Problem**: Complex merge operations and calculations
- **Impact**: Delays in watchlist tab rendering
- **Location**: Lines 51-70 in `LetterboxdApp.py`

### 3. **Repeated Dataframe Operations**
- **Problem**: Multiple filtering operations in sidebar
- **Impact**: Slower interaction response
- **Location**: Lines 120-180 in `LetterboxdApp.py`

### 4. **Dynamic Chart Generation**
- **Problem**: Charts created on each interaction
- **Impact**: Inconsistent performance
- **Location**: Various tab sections

## Optimization Strategies

### Phase 1: Immediate Wins (High Impact, Low Effort)

#### 1.1 Implement Modern Caching
```python
# Replace session state with @st.cache_data
@st.cache_data(ttl=3600)  # Cache for 1 hour
def load_precomputed_data():
    # Load all dataframes
    return dataframes

@st.cache_data(ttl=3600)
def process_shap_values(watchlist_df, algo_features_df):
    # Process SHAP values
    return shap_df
```

**Expected Impact**: 60-80% reduction in initial load time

#### 1.2 Lazy Loading for Tabs
```python
# Only load data when tab is accessed
if st.session_state.get('current_tab') != 'actor_tab':
    # Don't load actor data until needed
    pass
```

**Expected Impact**: 40-50% reduction in memory usage

#### 1.3 Optimize Sidebar Filtering
```python
# Use vectorized operations instead of repeated filtering
def apply_filters(df, filters):
    mask = pd.Series([True] * len(df))
    for filter_name, filter_value in filters.items():
        mask &= (df[filter_name] == filter_value)
    return df[mask]
```

**Expected Impact**: 30-40% faster sidebar interactions

### Phase 2: Database Optimizations (Medium Impact, Medium Effort)

#### 2.1 Combine SQL Queries
```sql
-- Instead of multiple queries, use CTEs
WITH base_data AS (
    SELECT * FROM precomputed_watchlist_query
),
algo_data AS (
    SELECT * FROM FILM_ALGO_SCORE
)
SELECT * FROM base_data 
LEFT JOIN algo_data ON base_data.FILM_ID = algo_data.FILM_ID
```

**Expected Impact**: 20-30% reduction in database load time

#### 2.2 Add Database Indexes
```sql
-- Add indexes for frequently filtered columns
CREATE INDEX idx_film_year ON FILM_YEAR(FILM_YEAR);
CREATE INDEX idx_film_genre ON FILM_GENRE(FILM_GENRE);
CREATE INDEX idx_film_runtime ON FILM_RUNTIME(FILM_RUNTIME);
```

**Expected Impact**: 15-25% faster filtering operations

#### 2.3 Implement Pagination
```python
# Load only visible data
def load_paginated_data(page=1, page_size=100):
    offset = (page - 1) * page_size
    return df.iloc[offset:offset + page_size]
```

**Expected Impact**: 50-70% reduction in memory usage for large datasets

### Phase 3: Advanced Optimizations (High Impact, High Effort)

#### 3.1 Implement Virtual Scrolling
```python
# Only render visible rows
def virtual_dataframe(df, height=400):
    # Implement virtual scrolling for large dataframes
    pass
```

**Expected Impact**: 80-90% reduction in rendering time for large datasets

#### 3.2 Background Data Processing
```python
# Process data in background threads
import threading

def background_data_processor():
    # Process data in background
    pass

thread = threading.Thread(target=background_data_processor)
thread.start()
```

**Expected Impact**: Improved perceived performance

#### 3.3 Progressive Loading
```python
# Load data progressively
def progressive_loader():
    # Load critical data first
    yield critical_data
    
    # Load secondary data
    yield secondary_data
    
    # Load optional data
    yield optional_data
```

**Expected Impact**: Better user experience with faster initial render

## Implementation Priority

### High Priority (Week 1)
1. **Modern Caching Implementation**
   - Replace session state with `@st.cache_data`
   - Implement TTL-based cache invalidation
   - Add cache monitoring

2. **Sidebar Optimization**
   - Vectorize filtering operations
   - Implement debounced filtering
   - Add filter state management

### Medium Priority (Week 2-3)
1. **Database Query Optimization**
   - Combine related queries
   - Add database indexes
   - Implement query result caching

2. **Lazy Loading Implementation**
   - Tab-based lazy loading
   - Conditional data processing
   - Progressive chart rendering

### Low Priority (Week 4+)
1. **Advanced UI Optimizations**
   - Virtual scrolling implementation
   - Background processing
   - Progressive loading

## Performance Monitoring

### Key Metrics to Track
1. **Initial Load Time**: Target < 5 seconds
2. **Interaction Response Time**: Target < 500ms
3. **Memory Usage**: Target < 500MB
4. **Chart Rendering Time**: Target < 1 second

### Monitoring Tools
1. **Enhanced Timing Analyzer**: Custom timing instrumentation
2. **Memory Profiler**: Track memory usage patterns
3. **Performance Testing Suite**: Automated performance tests
4. **User Experience Metrics**: Real user performance data

## Success Criteria

### Performance Targets
- **Initial Load**: Reduce from 18-20s to < 5s (75% improvement)
- **Interaction Response**: Reduce from 500-800ms to < 200ms (60% improvement)
- **Memory Usage**: Reduce from 800MB+ to < 500MB (40% improvement)
- **Chart Rendering**: Reduce from 1-2s to < 500ms (75% improvement)

### User Experience Targets
- **Time to Interactive**: < 3 seconds
- **Perceived Performance**: "Instant" response to user interactions
- **Memory Efficiency**: No memory leaks or excessive usage
- **Reliability**: 99.9% uptime with consistent performance

## Risk Assessment

### Low Risk Optimizations
- Caching implementation
- Sidebar optimization
- Database indexing

### Medium Risk Optimizations
- Query combination
- Lazy loading
- Progressive rendering

### High Risk Optimizations
- Virtual scrolling
- Background processing
- Major architectural changes

## Testing Strategy

### Unit Testing
- Test individual optimization functions
- Verify cache behavior
- Validate data integrity

### Integration Testing
- Test complete user workflows
- Verify performance improvements
- Check memory usage patterns

### Performance Testing
- Automated performance regression tests
- Load testing with realistic data volumes
- Memory leak detection

## Rollout Plan

### Phase 1: Foundation (Week 1)
- Implement basic caching
- Optimize sidebar filtering
- Add performance monitoring

### Phase 2: Database (Week 2)
- Optimize database queries
- Add indexes
- Implement query caching

### Phase 3: Advanced (Week 3-4)
- Implement lazy loading
- Add progressive rendering
- Optimize chart generation

### Phase 4: Polish (Week 5)
- Fine-tune performance
- Add advanced monitoring
- Document optimizations

## Conclusion

This optimization plan provides a systematic approach to improving the Letterboxd Streamlit app's performance. By implementing these optimizations in phases, we can achieve significant performance improvements while minimizing risk and maintaining code quality.

The key is to start with high-impact, low-risk optimizations and gradually implement more advanced techniques based on measured improvements and user feedback. 