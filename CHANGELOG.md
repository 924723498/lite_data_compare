# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2024-12-29

### Added
- Initial release
- Support for PostgreSQL and Doris database comparison
- Multi-database and multi-schema comparison support
- Custom table name mapping configuration
- CSV report generation
- Console report output
- Save results to Doris table (optional)
- Support for `row_kind` field filtering (only count insert and update records)
- Schema mapping configuration (support different schemas for different databases)
- Database mapping configuration (custom database name mapping)
- Batch insert for better performance
- Automatic result table creation

### Features
- Table-level comparison (check which tables are collected/not collected)
- Data volume comparison (check data volume differences)
- Time-point based comparison (based on update_time field)
- Comprehensive reporting (console + CSV + Doris table)

