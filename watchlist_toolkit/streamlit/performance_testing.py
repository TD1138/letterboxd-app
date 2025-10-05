import time
import psutil
import gc
import pandas as pd
import numpy as np
import json
from datetime import datetime
import subprocess
import sys
import os

class PerformanceTester:
    """Systematic performance testing for Streamlit app optimizations"""
    
    def __init__(self, test_config=None):
        self.results = []
        self.test_config = test_config or self.default_config()
        self.current_test = None
        
    def default_config(self):
        """Default test configuration"""
        return {
            'iterations_per_test': 3,
            'warmup_runs': 1,
            'memory_monitoring': True,
            'cpu_monitoring': True,
            'tests': [
                'baseline',
                'cached_data_loading',
                'lazy_chart_creation',
                'optimized_queries',
                'reduced_dataframe_operations'
            ]
        }
    
    def measure_performance(self, test_name, operation_func, *args, **kwargs):
        """Measure performance of a specific operation"""
        print(f"Testing: {test_name}")
        
        # Warmup runs
        for i in range(self.test_config['warmup_runs']):
            print(f"  Warmup run {i+1}/{self.test_config['warmup_runs']}")
            operation_func(*args, **kwargs)
            gc.collect()
        
        # Actual test runs
        timings = []
        memory_usage = []
        cpu_usage = []
        
        for i in range(self.test_config['iterations_per_test']):
            print(f"  Test run {i+1}/{self.test_config['iterations_per_test']}")
            
            # Memory before
            memory_before = psutil.Process().memory_info().rss / 1024 / 1024  # MB
            cpu_before = psutil.cpu_percent(interval=0.1)
            
            # Time the operation
            start_time = time.time()
            result = operation_func(*args, **kwargs)
            end_time = time.time()
            
            # Memory and CPU after
            memory_after = psutil.Process().memory_info().rss / 1024 / 1024  # MB
            cpu_after = psutil.cpu_percent(interval=0.1)
            
            # Record metrics
            timings.append(end_time - start_time)
            memory_usage.append(memory_after - memory_before)
            cpu_usage.append((cpu_before + cpu_after) / 2)
            
            # Cleanup
            gc.collect()
            time.sleep(0.5)  # Brief pause between runs
        
        # Calculate statistics
        stats = {
            'test_name': test_name,
            'timestamp': datetime.now().isoformat(),
            'iterations': self.test_config['iterations_per_test'],
            'timing': {
                'mean': np.mean(timings),
                'std': np.std(timings),
                'min': np.min(timings),
                'max': np.max(timings),
                'values': timings
            },
            'memory': {
                'mean': np.mean(memory_usage),
                'std': np.std(memory_usage),
                'min': np.min(memory_usage),
                'max': np.max(memory_usage),
                'values': memory_usage
            },
            'cpu': {
                'mean': np.mean(cpu_usage),
                'std': np.std(cpu_usage),
                'min': np.min(cpu_usage),
                'max': np.max(cpu_usage),
                'values': cpu_usage
            }
        }
        
        self.results.append(stats)
        print(f"  Completed: {stats['timing']['mean']:.3f}s ± {stats['timing']['std']:.3f}s")
        return stats
    
    def run_streamlit_test(self, app_file, test_name):
        """Run a Streamlit app test and measure startup time"""
        print(f"Testing Streamlit app: {app_file}")
        
        def run_app():
            # Start Streamlit process
            process = subprocess.Popen([
                sys.executable, '-m', 'streamlit', 'run', app_file,
                '--server.headless', 'true',
                '--server.port', '8501',
                '--server.address', 'localhost'
            ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            
            # Wait for startup (look for "You can now view your Streamlit app" message)
            startup_time = None
            start_time = time.time()
            
            while True:
                output = process.stdout.readline().decode()
                if not output and process.poll() is not None:
                    break
                
                if "You can now view your Streamlit app" in output:
                    startup_time = time.time() - start_time
                    break
                
                # Timeout after 30 seconds
                if time.time() - start_time > 30:
                    break
            
            # Terminate process
            process.terminate()
            process.wait()
            
            return startup_time or 30.0  # Return timeout if startup not detected
        
        return self.measure_performance(test_name, run_app)
    
    def compare_results(self, baseline_test, comparison_test):
        """Compare two test results"""
        baseline = next((r for r in self.results if r['test_name'] == baseline_test), None)
        comparison = next((r for r in self.results if r['test_name'] == comparison_test), None)
        
        if not baseline or not comparison:
            print(f"Could not find test results for {baseline_test} or {comparison_test}")
            return None
        
        timing_improvement = ((baseline['timing']['mean'] - comparison['timing']['mean']) / 
                            baseline['timing']['mean']) * 100
        
        memory_improvement = ((baseline['memory']['mean'] - comparison['memory']['mean']) / 
                            abs(baseline['memory']['mean'])) * 100 if baseline['memory']['mean'] != 0 else 0
        
        return {
            'baseline_test': baseline_test,
            'comparison_test': comparison_test,
            'timing_improvement_percent': timing_improvement,
            'memory_improvement_percent': memory_improvement,
            'baseline_timing': baseline['timing']['mean'],
            'comparison_timing': comparison['timing']['mean'],
            'baseline_memory': baseline['memory']['mean'],
            'comparison_memory': comparison['memory']['mean']
        }
    
    def generate_report(self, output_file=None):
        """Generate a comprehensive performance report"""
        if not self.results:
            print("No test results to report")
            return
        
        report = {
            'test_config': self.test_config,
            'summary': self.generate_summary(),
            'detailed_results': self.results,
            'comparisons': self.generate_comparisons(),
            'recommendations': self.generate_recommendations()
        }
        
        # Save to file
        if output_file:
            with open(output_file, 'w') as f:
                json.dump(report, f, indent=2, default=str)
            print(f"Report saved to {output_file}")
        
        # Print summary
        self.print_summary(report['summary'])
        
        return report
    
    def generate_summary(self):
        """Generate summary statistics"""
        if not self.results:
            return {}
        
        summary = {
            'total_tests': len(self.results),
            'fastest_test': min(self.results, key=lambda x: x['timing']['mean']),
            'slowest_test': max(self.results, key=lambda x: x['timing']['mean']),
            'lowest_memory': min(self.results, key=lambda x: x['memory']['mean']),
            'highest_memory': max(self.results, key=lambda x: x['memory']['mean']),
            'timing_range': {
                'min': min(r['timing']['mean'] for r in self.results),
                'max': max(r['timing']['mean'] for r in self.results),
                'range': max(r['timing']['mean'] for r in self.results) - min(r['timing']['mean'] for r in self.results)
            }
        }
        
        return summary
    
    def generate_comparisons(self):
        """Generate pairwise comparisons"""
        comparisons = []
        baseline = self.results[0] if self.results else None
        
        if not baseline:
            return comparisons
        
        for result in self.results[1:]:
            comparison = self.compare_results(baseline['test_name'], result['test_name'])
            if comparison:
                comparisons.append(comparison)
        
        return comparisons
    
    def generate_recommendations(self):
        """Generate performance recommendations"""
        recommendations = []
        
        if not self.results:
            return recommendations
        
        # Find the fastest test
        fastest = min(self.results, key=lambda x: x['timing']['mean'])
        slowest = max(self.results, key=lambda x: x['timing']['mean'])
        
        if fastest['test_name'] != slowest['test_name']:
            improvement = ((slowest['timing']['mean'] - fastest['timing']['mean']) / 
                         slowest['timing']['mean']) * 100
            recommendations.append({
                'type': 'timing_optimization',
                'message': f"Use {fastest['test_name']} instead of {slowest['test_name']} for {improvement:.1f}% performance improvement",
                'impact': 'high' if improvement > 20 else 'medium' if improvement > 10 else 'low'
            })
        
        # Memory recommendations
        lowest_memory = min(self.results, key=lambda x: x['memory']['mean'])
        highest_memory = max(self.results, key=lambda x: x['memory']['mean'])
        
        if lowest_memory['test_name'] != highest_memory['test_name']:
            memory_diff = highest_memory['memory']['mean'] - lowest_memory['memory']['mean']
            recommendations.append({
                'type': 'memory_optimization',
                'message': f"Use {lowest_memory['test_name']} to save {memory_diff:.1f}MB of memory compared to {highest_memory['test_name']}",
                'impact': 'high' if memory_diff > 100 else 'medium' if memory_diff > 50 else 'low'
            })
        
        return recommendations
    
    def print_summary(self, summary):
        """Print summary to console"""
        print("\n" + "="*60)
        print("PERFORMANCE TEST SUMMARY")
        print("="*60)
        
        if 'fastest_test' in summary:
            print(f"Fastest Test: {summary['fastest_test']['test_name']} ({summary['fastest_test']['timing']['mean']:.3f}s)")
            print(f"Slowest Test: {summary['slowest_test']['test_name']} ({summary['slowest_test']['timing']['mean']:.3f}s)")
            print(f"Timing Range: {summary['timing_range']['range']:.3f}s")
        
        print(f"Total Tests: {summary.get('total_tests', 0)}")
        print("="*60)

def run_comprehensive_tests():
    """Run comprehensive performance tests"""
    tester = PerformanceTester()
    
    # Test different app versions
    app_files = [
        ('LetterboxdApp.py', 'baseline'),
        ('LetterboxdAppTIMINGS.py', 'timing_instrumented'),
        ('timing_analysis_enhanced.py', 'enhanced_caching')
    ]
    
    for app_file, test_name in app_files:
        if os.path.exists(f"watchlist_toolkit/streamlit/archive/{app_file}"):
            tester.run_streamlit_test(f"watchlist_toolkit/streamlit/archive/{app_file}", test_name)
    
    # Generate report
    report = tester.generate_report("performance_test_report.json")
    
    return report

if __name__ == "__main__":
    # Run comprehensive tests
    report = run_comprehensive_tests()
    
    # Print key findings
    if report and 'recommendations' in report:
        print("\nKEY RECOMMENDATIONS:")
        for rec in report['recommendations']:
            print(f"• {rec['message']} (Impact: {rec['impact']})") 