"""Entry point for the supervised soil-moisture model, delegated to batch processing."""

from __future__ import annotations

from spark.transformations.process_batch import main

if __name__ == "__main__":
    main()
