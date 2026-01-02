# Flyte Competitive Research Pipeline

A Flyte v2 workflow that automates competitive sales battlecard research and updates.

## Overview

This pipeline:
1. Imports sales battlecards from a Notion-style zip export
2. Uses the `$` prefixed entry as a template defining required sections
3. Performs deep research using Tavily search to validate and update competitor information
4. Only updates sections where information is outdated or missing
5. Outputs an updated zip file and a Flyte report with rendered results

## Setup

### Prerequisites

- Python 3.11+
- Union.ai account (for remote execution)
- API keys for:
  - Tavily (web search)
  - Anthropic (Claude LLM)

### Installation

```bash
pip install -r requirements.txt
```

### Configure Secrets

```bash
flyte create secret TAVILY_API_KEY <your-tavily-key>
flyte create secret ANTHROPIC_API_KEY <your-anthropic-key>
```

### Update config.yaml

Edit `config.yaml` with your Union.ai endpoint and project details.

## Usage

### Remote Execution (Recommended)

```bash
python battlecard_research.py productdifferentation.zip
```

This will:
1. Upload the workflow to Union.ai
2. Execute the research pipeline
3. Save `updated_battlecards.zip` locally
4. Print a URL to view the report

### Local Execution (Testing)

```bash
FLYTE_LOCAL=1 python battlecard_research.py productdifferentation.zip
```

Note: Local execution requires API keys in environment variables.

## Input Format

The input zip file should be a Notion export containing:
- Markdown files for each competitor
- One file prefixed with `$` (e.g., `$Flyte Union.md`) that serves as the template

### Template Structure

The template file defines the sections that should appear in every battlecard:

```markdown
# $Your Product

Key: Value
...

## Overview & Background
[Template content]

## Key Terminology & Concept Mapping
[Template content]

## Pricing & Packaging
[Template content]

...
```

## Output

### Zip File
Contains updated markdown battlecards with:
- Original header fields preserved
- Sections populated/updated based on research
- Template structure applied to all competitors

### Flyte Report
A rendered report showing:
- Summary of changes made
- Per-competitor breakdown
- Sources used for updates
- Full updated battlecard content

## Architecture

```
run_pipeline (main orchestrator)
├── extract_battlecards (parse zip)
├── get_template (find $ entry)
├── get_competitors (filter non-template entries)
├── research_all_competitors (parallel research)
│   └── research_battlecard (per competitor)
│       └── research_section (per section, uses Tavily + LLM)
├── create_output_zip (package results)
└── generate_report (create Flyte report)
```

All competitor research runs in parallel using `asyncio.gather()` for efficiency.
