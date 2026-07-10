import itertools
import os
import shutil
import subprocess
import sys
import time

def main():
    scenarios = ['1', '2']
    detectors = ['adwin', 'ph', 'kswin']
    drift_types = ['linear', 'exponential']
    
    combinations = list(itertools.product(scenarios, detectors, drift_types))
    total = len(combinations)
    
    print(f"Starting {total} experimental runs...")
    
    for i, (scenario, detector, drift_type) in enumerate(combinations, 1):
        print("\n" + "="*80)
        print(f"[{i}/{total}] Running {detector.upper()} - {drift_type.capitalize()} - Scenario {scenario}")
        print("="*80)
        
        # Step A: Directories
        out_dir = os.path.join(".", "visuals", detector, drift_type, f"scenario_{scenario}")
        os.makedirs(out_dir, exist_ok=True)
        
        # Step B: Clear stream and results
        for d in ["./stream_data", "./results", "./checkpoints"]:
            if os.path.exists(d):
                shutil.rmtree(d)
            os.makedirs(d, exist_ok=True)
            
        # Commands
        spark_cmd = [sys.executable, "spark_correlation.py"]
        edge_cmd = [
            sys.executable, "edge_runners.py", 
            "--scenario", scenario, 
            "--detector", detector, 
            "--drift_type", drift_type, 
            "--duration", "90"
        ]
        
        # Step C: Start spark
        print("   Starting spark_correlation.py...")
        spark_proc = subprocess.Popen(spark_cmd)
        
        # Give Spark a moment to initialize its input stream watcher
        time.sleep(3)
        
        # Step D: Start edge simulation
        print("   Starting edge_runners.py...")
        edge_proc = subprocess.Popen(edge_cmd)
        
        # Step E: Wait 90s
        print("   Simulation running for 90 seconds...")
        time.sleep(90)
        
        # Step F: Terminate both gracefully
        print("   Terminating edge_runners.py...")
        edge_proc.terminate()
        edge_proc.wait()
        
        print("   Terminating spark_correlation.py gracefully (waiting for post-stream analytics)...")
        spark_proc.terminate()
        spark_proc.wait()
        
        # Step G: Run visualization
        print("   Generating visuals...")
        viz_cmd = [
            sys.executable, "visualize.py", 
            "--out_dir", out_dir, 
            "--scenario", scenario, 
            "--detector", detector, 
            "--drift_type", drift_type
        ]
        subprocess.run(viz_cmd, check=True)
        
    print("\n✅ All 12 experimental permutations completed successfully.")

if __name__ == "__main__":
    main()
