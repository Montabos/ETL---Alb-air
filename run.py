#!/usr/bin/env python3
"""
Alb'Air - Main entry point
Launches the complete ETL pipeline
"""

import sys
from pathlib import Path

# Add pipeline to Python path
project_root = Path(__file__).parent
pipeline_path = project_root / "pipeline"
sys.path.insert(0, str(pipeline_path))

# Import and launch the pipeline
from start import main

if __name__ == "__main__":
    main()


