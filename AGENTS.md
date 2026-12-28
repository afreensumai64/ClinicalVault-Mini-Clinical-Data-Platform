# Workspace Rules & Engineering Standards — ClinicalVault

## Project Context
We are building **ClinicalVault**, a privacy-first clinical ETL and research query platform for the Dumroo Hackathon 2026 (Problem 3: Healthcare — Mini Clinical Data Platform). Total build window is 3 hours.

## Hardware & Performance Constraints (CRITICAL)
- **8 GB RAM Limit:** The input dataset (`observations.csv` has 1,480,409 rows; total ~340 MB uncompressed) MUST NOT be loaded recklessly into huge unoptimized Python dictionaries.
- **Engine Choice:** Use **DuckDB** (`duckdb`) or chunked **SQLite + Pandas** (`chunksize=100000`) so the entire 1.89M-row pipeline executes in under 15 seconds using less than 500 MB RAM.
- **Zero Hardcoded Data Paths or Answers:** The pipeline MUST accept `--data-dir <path>` via CLI (and folder input in UI) with zero patient IDs or precomputed counts hardcoded.

## UI & Documentation Rules
- **Light Theme Only:** Use a crisp light-mode interface (`#FAFAFC` background) with violet (`#7C3AED`), lilac (`#F3E8FF`), and teal (`#0D9488`) accents. Never use dark mode or yellow themes.
- **No Emojis:** Never include emojis in UI headers, logs, code comments, or README files. Use clean typography and status badges.
- **Do Not Upload Raw Data:** Add `data/` and `*.csv` and `*.db` / `*.duckdb` to `.gitignore`.
