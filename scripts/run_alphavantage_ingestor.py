#!/usr/bin/env python3
"""
Script to run the AlphaVantage data ingestor.
"""

import sys
import os

# Add project root to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

from ingestion.alphavantage.alphavantage_ingestor import main

if __name__ == "__main__":
    main()
