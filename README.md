## Repository Structure

This repository documents the `x_org` recommendation home-mixer pipeline.

- `x_org/`: Original codebase from x.com, kept as the reference implementation.
- `gettr/`: Personal re-implementation (mimic) designed to remain architecture-compatible with an existing offline recommendation system.

Some computation logic is being migrated from Spark jobs running on Databricks to a real-time microservice system.
It is not yet connected to any existing production codebase.

