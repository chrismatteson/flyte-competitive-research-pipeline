"""
Flyte v2 Competitive Research Pipeline

This workflow:
1. Imports sales battlecards from a Notion-style zip export
2. Uses the $ prefixed entry as a template for required sections
3. Performs deep research to validate and update competitor information
4. Saves updated battlecards as a zip file
5. Generates a Flyte report with the rendered results
"""

import asyncio
import hashlib
import io
import os
import re
import zipfile
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

import flyte
from flyte.io import File

# Environment configuration
env = flyte.TaskEnvironment(
    name="battlecard-research",
    secrets=["tavily_api_key", "anthropic_api_key"],
    image=flyte.Image.from_debian_base(python_version=(3, 11)).with_pip_packages(
        "flyte>=2.0.0b31",
        "tavily-python",
        "litellm",
        "pydantic>=2.0",
    ).with_source_file(Path("productdifferentation.zip")),
    resources=flyte.Resources(cpu="2", memory="4Gi"),
)


@dataclass
class BattlecardSection:
    """A section within a battlecard"""
    name: str
    content: str
    is_template: bool = False  # True if this is placeholder text


@dataclass
class Battlecard:
    """A competitor battlecard"""
    name: str
    filename: str
    header_fields: dict[str, str] = field(default_factory=dict)
    sections: list[BattlecardSection] = field(default_factory=list)
    raw_content: str = ""
    is_template: bool = False


@dataclass
class ResearchResult:
    """Result of deep research for a battlecard section"""
    section_name: str
    original_content: str
    researched_content: str
    sources: list[str] = field(default_factory=list)
    has_changes: bool = False


@dataclass
class UpdatedBattlecard:
    """A battlecard with research updates applied"""
    battlecard: Battlecard
    research_results: list[ResearchResult] = field(default_factory=list)
    updated_content: str = ""


@env.task
def extract_battlecards() -> list[Battlecard]:
    """Extract battlecards from the nested zip file structure."""
    battlecards = []

    # Read from the file bundled in the image
    zip_path = Path(__file__).parent / "productdifferentation.zip"

    # Handle nested zip structure (outer zip contains inner zip)
    with zipfile.ZipFile(zip_path, 'r') as outer_zip:
        for outer_name in outer_zip.namelist():
            if outer_name.endswith('.zip'):
                inner_data = outer_zip.read(outer_name)
                with zipfile.ZipFile(io.BytesIO(inner_data), 'r') as inner_zip:
                    for name in inner_zip.namelist():
                        if name.endswith('.md') and 'Product Differentiation/' in name:
                            content = inner_zip.read(name).decode('utf-8')
                            filename = os.path.basename(name)
                            battlecard = parse_battlecard(content, filename)
                            battlecards.append(battlecard)

    return battlecards


def parse_battlecard(content: str, filename: str) -> Battlecard:
    """Parse a markdown battlecard into structured data."""
    lines = content.strip().split('\n')

    # Extract name from first line (# Title)
    name = ""
    if lines and lines[0].startswith('# '):
        name = lines[0][2:].strip()

    # Check if this is the template (starts with $)
    is_template = name.startswith('$')
    if is_template:
        name = name[1:].strip()  # Remove $ prefix

    # Parse header fields (Key: Value format before first ## section)
    header_fields = {}
    sections = []
    current_section = None
    current_content = []
    in_header = True

    for line in lines[1:]:
        if line.startswith('## '):
            # Save previous section if exists
            if current_section:
                sections.append(BattlecardSection(
                    name=current_section,
                    content='\n'.join(current_content).strip(),
                    is_template=is_placeholder_content('\n'.join(current_content))
                ))
            current_section = line[3:].strip()
            current_content = []
            in_header = False
        elif in_header and ':' in line and not line.startswith('|'):
            # Header field
            key, value = line.split(':', 1)
            header_fields[key.strip()] = value.strip()
        elif current_section:
            current_content.append(line)

    # Save last section
    if current_section:
        sections.append(BattlecardSection(
            name=current_section,
            content='\n'.join(current_content).strip(),
            is_template=is_placeholder_content('\n'.join(current_content))
        ))

    return Battlecard(
        name=name,
        filename=filename,
        header_fields=header_fields,
        sections=sections,
        raw_content=content,
        is_template=is_template
    )


def is_placeholder_content(content: str) -> bool:
    """Check if content contains placeholder markers like [text]."""
    # Look for [placeholder] patterns
    placeholder_pattern = r'\[[\w\s\-/,\.]+\]'
    return bool(re.search(placeholder_pattern, content))


@env.task
def get_template(battlecards: list[Battlecard]) -> Battlecard:
    """Find and return the template battlecard ($ prefixed)."""
    for bc in battlecards:
        if bc.is_template:
            return bc
    raise ValueError("No template battlecard found (entry starting with $)")


@env.task
def get_competitors(battlecards: list[Battlecard]) -> list[Battlecard]:
    """Return all non-template battlecards."""
    return [bc for bc in battlecards if not bc.is_template]


async def call_llm_with_retry(
    prompt: str,
    anthropic_api_key: str,
    max_retries: int = 5,
    base_delay: float = 1.0,
) -> str:
    """Call LLM with exponential backoff retry for rate limiting."""
    import litellm
    import random

    last_exception = None

    for attempt in range(max_retries):
        try:
            response = await asyncio.to_thread(
                litellm.completion,
                model="claude-sonnet-4-20250514",
                messages=[{"role": "user", "content": prompt}],
                api_key=anthropic_api_key,
                max_tokens=2000,
            )
            return response.choices[0].message.content.strip()
        except Exception as e:
            last_exception = e
            error_str = str(e).lower()

            # Check if this is a rate limit error
            is_rate_limit = any(x in error_str for x in [
                "rate_limit", "rate limit", "429", "too many requests",
                "overloaded", "capacity"
            ])

            if is_rate_limit and attempt < max_retries - 1:
                # Exponential backoff with jitter
                delay = base_delay * (2 ** attempt) + random.uniform(0, 1)
                print(f"Rate limited, retrying in {delay:.1f}s (attempt {attempt + 1}/{max_retries})")
                await asyncio.sleep(delay)
            elif attempt < max_retries - 1:
                # For other errors, shorter retry
                delay = base_delay + random.uniform(0, 0.5)
                print(f"LLM error: {e}, retrying in {delay:.1f}s")
                await asyncio.sleep(delay)
            else:
                raise last_exception

    raise last_exception


@flyte.trace
async def research_section(
    competitor_name: str,
    section_name: str,
    current_content: str,
    template_content: str,
) -> ResearchResult:
    """Research a specific section for a competitor."""
    from tavily import TavilyClient

    tavily_api_key = os.environ.get("TAVILY_API_KEY")
    anthropic_api_key = os.environ.get("ANTHROPIC_API_KEY")

    if not tavily_api_key or not anthropic_api_key:
        # Return unchanged if no API keys (for local testing)
        return ResearchResult(
            section_name=section_name,
            original_content=current_content,
            researched_content=current_content,
            sources=[],
            has_changes=False
        )

    tavily = TavilyClient(api_key=tavily_api_key)

    # Determine what to research based on section
    search_queries = generate_search_queries(competitor_name, section_name)

    # Perform searches
    all_results = []
    for query in search_queries[:3]:  # Limit to 3 queries per section
        try:
            response = tavily.search(
                query=query,
                search_depth="advanced",
                max_results=5,
                include_raw_content=False
            )
            all_results.extend(response.get('results', []))
        except Exception as e:
            print(f"Search error for '{query}': {e}")

    if not all_results:
        return ResearchResult(
            section_name=section_name,
            original_content=current_content,
            researched_content=current_content,
            sources=[],
            has_changes=False
        )

    # Summarize search results
    search_context = "\n\n".join([
        f"Source: {r.get('url', 'unknown')}\n{r.get('content', '')}"
        for r in all_results[:10]
    ])

    # Use LLM to synthesize research
    prompt = f"""You are updating a sales battlecard section for {competitor_name}.

SECTION: {section_name}

CURRENT CONTENT:
{current_content if current_content else "(empty)"}

TEMPLATE FORMAT (follow this structure):
{template_content}

RECENT RESEARCH:
{search_context}

INSTRUCTIONS:
1. If the current content is empty or just a placeholder, fill it in based on the research
2. If the current content has real information, only update it if the research shows something is outdated or wrong
3. If the research doesn't reveal anything new or different, return the current content unchanged
4. Follow the template format for structure
5. Be factual and cite specific details when possible
6. For pricing, use current public information only

Return ONLY the updated section content (no explanations). If no changes needed, return the exact current content."""

    try:
        new_content = await call_llm_with_retry(prompt, anthropic_api_key)

        # Determine if content actually changed
        has_changes = normalize_content(new_content) != normalize_content(current_content)

        return ResearchResult(
            section_name=section_name,
            original_content=current_content,
            researched_content=new_content if has_changes else current_content,
            sources=[r.get('url', '') for r in all_results[:5] if r.get('url')],
            has_changes=has_changes
        )
    except Exception as e:
        print(f"LLM error after retries: {e}")
        return ResearchResult(
            section_name=section_name,
            original_content=current_content,
            researched_content=current_content,
            sources=[],
            has_changes=False
        )


def normalize_content(content: str) -> str:
    """Normalize content for comparison."""
    return re.sub(r'\s+', ' ', content.strip().lower())


def generate_search_queries(competitor: str, section: str) -> list[str]:
    """Generate search queries for a competitor section."""
    queries = {
        "Overview & Background": [
            f"{competitor} company overview 2024 2025",
            f"{competitor} funding latest news",
            f"what is {competitor} product",
        ],
        "Key Terminology & Concept Mapping": [
            f"{competitor} key features concepts",
            f"{competitor} vs Flyte comparison",
        ],
        "Pricing & Packaging": [
            f"{competitor} pricing 2024 2025",
            f"{competitor} enterprise pricing tiers",
        ],
        "When They Win (and Why)": [
            f"{competitor} customer reviews",
            f"why choose {competitor}",
            f"{competitor} use cases success stories",
        ],
        "Where Flyte Wins": [
            f"{competitor} limitations drawbacks",
            f"{competitor} vs Flyte advantages",
            f"{competitor} criticism issues",
        ],
        "Competitive Traps (What NOT to say)": [
            f"{competitor} vs Flyte debate",
            f"{competitor} strengths",
        ],
        "Quick Talking Points": [
            f"{competitor} key differentiators",
        ],
        "Key Resources": [
            f"{competitor} case studies",
            f"{competitor} documentation",
        ],
    }

    return queries.get(section, [f"{competitor} {section}"])


@env.task
async def research_battlecard(
    battlecard: Battlecard,
    template: Battlecard,
) -> UpdatedBattlecard:
    """Research and update all sections of a battlecard."""
    # Build template section lookup
    template_sections = {s.name: s.content for s in template.sections}

    # Research each template section
    research_tasks = []
    sections_to_research = []

    for section_name in template_sections.keys():
        # Find existing section in battlecard
        existing = next(
            (s for s in battlecard.sections if s.name == section_name),
            None
        )
        current_content = existing.content if existing else ""

        sections_to_research.append(section_name)
        research_tasks.append(
            research_section(
                battlecard.name,
                section_name,
                current_content,
                template_sections[section_name]
            )
        )

    # Execute all research in parallel
    research_results = await asyncio.gather(*research_tasks)

    # Build updated content
    updated_content = build_updated_markdown(battlecard, research_results, template)

    return UpdatedBattlecard(
        battlecard=battlecard,
        research_results=list(research_results),
        updated_content=updated_content
    )


def build_updated_markdown(
    battlecard: Battlecard,
    research_results: list[ResearchResult],
    template: Battlecard
) -> str:
    """Build the updated markdown content for a battlecard."""
    lines = [f"# {battlecard.name}", ""]

    # Add header fields
    for key, value in battlecard.header_fields.items():
        lines.append(f"{key}: {value}")

    if battlecard.header_fields:
        lines.append("")

    # Add sections in template order
    template_section_order = [s.name for s in template.sections]
    results_by_section = {r.section_name: r for r in research_results}

    for section_name in template_section_order:
        lines.append(f"## {section_name}")
        lines.append("")
        if section_name in results_by_section:
            lines.append(results_by_section[section_name].researched_content)
        lines.append("")

    return '\n'.join(lines)


@env.task
async def research_all_competitors(
    competitors: list[Battlecard],
    template: Battlecard,
) -> list[UpdatedBattlecard]:
    """Research all competitors in parallel."""
    tasks = [
        research_battlecard(bc, template)
        for bc in competitors
    ]
    return await asyncio.gather(*tasks)


@env.task
async def create_output_zip(
    updated_battlecards: list[UpdatedBattlecard],
    template: Battlecard,
) -> File:
    """Create a zip file with all updated battlecards."""
    import tempfile

    # Create zip in a temp file
    with tempfile.NamedTemporaryFile(suffix='.zip', delete=False) as tmp:
        tmp_path = tmp.name

    with zipfile.ZipFile(tmp_path, 'w', zipfile.ZIP_DEFLATED) as zf:
        # Add template (unchanged)
        template_filename = f"${template.name}.md"
        zf.writestr(
            f"battlecards/{template_filename}",
            template.raw_content
        )

        # Add updated battlecards
        for updated in updated_battlecards:
            filename = f"battlecards/{updated.battlecard.name}.md"
            zf.writestr(filename, updated.updated_content)

    # Return as Flyte File
    return await File.from_local(tmp_path)


def build_report_html(
    updated_battlecards: list[UpdatedBattlecard],
    template: Battlecard,
) -> str:
    """Build HTML report content."""
    import html

    total_changes = sum(
        sum(1 for r in u.research_results if r.has_changes)
        for u in updated_battlecards
    )

    sections = []

    # Summary section
    sections.append(f"""
    <h1>Competitive Research Report</h1>
    <h2>Summary</h2>
    <ul>
        <li><strong>Competitors analyzed:</strong> {len(updated_battlecards)}</li>
        <li><strong>Total sections updated:</strong> {total_changes}</li>
        <li><strong>Template sections:</strong> {len(template.sections)}</li>
    </ul>
    <hr/>
    """)

    # Individual competitor reports
    for updated in updated_battlecards:
        changes = [r for r in updated.research_results if r.has_changes]

        sections.append(f"""
        <h2>{html.escape(updated.battlecard.name)}</h2>
        <p><strong>Sections Updated:</strong> {len(changes)}</p>
        """)

        if changes:
            for result in changes:
                sources_html = "".join(
                    f'<li><a href="{html.escape(s)}">{html.escape(s)}</a></li>'
                    for s in result.sources[:3]
                )
                sections.append(f"""
                <h3>{html.escape(result.section_name)}</h3>
                <pre style="white-space: pre-wrap; background: #f5f5f5; padding: 10px; border-radius: 5px;">{html.escape(result.researched_content)}</pre>
                <p><strong>Sources:</strong></p>
                <ul>{sources_html}</ul>
                <hr/>
                """)
        else:
            sections.append("<p><em>No updates needed - all information is current.</em></p><hr/>")

    # Full battlecard content
    sections.append("<h1>Full Updated Battlecards</h1>")
    for updated in updated_battlecards:
        sections.append(f"""
        <h2>{html.escape(updated.battlecard.name)}</h2>
        <pre style="white-space: pre-wrap; background: #f5f5f5; padding: 10px; border-radius: 5px;">{html.escape(updated.updated_content)}</pre>
        <hr/>
        """)

    # Return just the content (no full HTML document wrapper)
    # flyte.report expects HTML fragments to be inserted into a div
    styles = """
    <style>
        .report-container { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; max-width: 1200px; margin: 0 auto; padding: 20px; }
        .report-container h1 { color: #333; border-bottom: 2px solid #007bff; padding-bottom: 10px; }
        .report-container h2 { color: #555; }
        .report-container h3 { color: #666; }
        .report-container pre { overflow-x: auto; white-space: pre-wrap; background: #f5f5f5; padding: 10px; border-radius: 5px; }
        .report-container a { color: #007bff; }
        .report-container hr { border: none; border-top: 1px solid #ddd; margin: 20px 0; }
    </style>
    """
    return f"""{styles}
    <div class="report-container">
        {''.join(sections)}
    </div>
    """


@env.task(report=True)
async def run_pipeline() -> File:
    """Main pipeline orchestrator."""
    # Extract battlecards from bundled zip file
    battlecards = extract_battlecards()
    print(f"Extracted {len(battlecards)} battlecards")

    # Get template and competitors
    template = get_template(battlecards)
    competitors = get_competitors(battlecards)
    print(f"Template: {template.name}")
    print(f"Competitors: {[c.name for c in competitors]}")

    # Research all competitors
    updated_battlecards = await research_all_competitors(competitors, template)

    # Generate and publish report
    report_html = build_report_html(updated_battlecards, template)
    await flyte.report.replace.aio(report_html)
    await flyte.report.flush.aio()

    # Create output zip
    output_zip = await create_output_zip(updated_battlecards, template)

    return output_zip


# Entry point for running the pipeline
if __name__ == "__main__":
    import sys

    async def main():
        # Initialize Flyte
        flyte.init_from_config()

        # Read input zip file path
        if len(sys.argv) > 1:
            zip_path = sys.argv[1]
        else:
            zip_path = "productdifferentation.zip"

        # Create File from local path
        zip_file = await File.from_local(zip_path)

        # Run locally or remotely based on environment
        if os.environ.get("FLYTE_LOCAL"):
            result = flyte.with_runcontext(mode="local").run(run_pipeline, zip_file=zip_file)
        else:
            result = flyte.run(run_pipeline, zip_file=zip_file)
            print(f"Execution URL: {result.url}")
            result.wait()

        output_file = result.output

        # Download output zip
        async with output_file.open() as fh:
            data = await fh.read()
            with open("updated_battlecards.zip", 'wb') as f:
                f.write(data)
        print("Saved updated_battlecards.zip")

    asyncio.run(main())
