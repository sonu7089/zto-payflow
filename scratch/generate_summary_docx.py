"""Generate the PayFlow final submission summary as a polished DOCX artifact."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterable, Sequence

import docx
from docx.enum.section import WD_SECTION_START
from docx.enum.table import WD_ALIGN_VERTICAL, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Inches, Pt, RGBColor


LOGGER = logging.getLogger(__name__)

OUTPUT_PATH = Path("docs") / "submission_summary.docx"
PREPARED_DATE = "May 24, 2026"

COLOR_NAVY = "0C2340"
COLOR_BLUE = "1F5E8C"
COLOR_GREEN = "2E7D32"
COLOR_AMBER = "B7791F"
COLOR_LIGHT_BLUE = "EAF3F8"
COLOR_LIGHT_GREEN = "EAF6ED"
COLOR_LIGHT_AMBER = "FFF7E6"
COLOR_LIGHT_GRAY = "F4F6F8"
COLOR_MID_GRAY = "6B7280"
COLOR_BORDER = "D5DCE3"
COLOR_WHITE = "FFFFFF"


def hex_to_rgb(color_hex: str) -> RGBColor:
    """Convert a six-character hex color string to a python-docx RGBColor."""
    color_hex = color_hex.replace("#", "")
    return RGBColor(int(color_hex[0:2], 16), int(color_hex[2:4], 16), int(color_hex[4:6], 16))


def set_cell_shading(cell: docx.table._Cell, color_hex: str) -> None:
    """Apply a background fill to a table cell."""
    shading = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{color_hex}"/>')
    cell._tc.get_or_add_tcPr().append(shading)


def set_cell_margins(
    cell: docx.table._Cell,
    top: int = 120,
    bottom: int = 120,
    left: int = 150,
    right: int = 150,
) -> None:
    """Set cell padding in twentieths of a point."""
    tc_pr = cell._tc.get_or_add_tcPr()
    tc_mar = tc_pr.first_child_found_in("w:tcMar")
    if tc_mar is None:
        tc_mar = OxmlElement("w:tcMar")
        tc_pr.append(tc_mar)

    for margin_name, margin_value in {
        "top": top,
        "bottom": bottom,
        "left": left,
        "right": right,
    }.items():
        node = tc_mar.find(qn(f"w:{margin_name}"))
        if node is None:
            node = OxmlElement(f"w:{margin_name}")
            tc_mar.append(node)
        node.set(qn("w:w"), str(margin_value))
        node.set(qn("w:type"), "dxa")


def set_cell_width(cell: docx.table._Cell, width_inches: float) -> None:
    """Set the preferred width for a table cell."""
    width = Inches(width_inches)
    cell.width = width
    tc_pr = cell._tc.get_or_add_tcPr()
    tc_w = tc_pr.first_child_found_in("w:tcW")
    if tc_w is None:
        tc_w = OxmlElement("w:tcW")
        tc_pr.append(tc_w)
    tc_w.set(qn("w:w"), str(int(width_inches * 1440)))
    tc_w.set(qn("w:type"), "dxa")


def set_table_borders(table: docx.table.Table, color_hex: str = COLOR_BORDER, size: str = "4") -> None:
    """Apply light borders to all sides and internal grid lines of a table."""
    tbl_pr = table._tbl.tblPr
    borders = parse_xml(
        f"""
        <w:tblBorders {nsdecls("w")}>
            <w:top w:val="single" w:sz="{size}" w:space="0" w:color="{color_hex}"/>
            <w:left w:val="single" w:sz="{size}" w:space="0" w:color="{color_hex}"/>
            <w:bottom w:val="single" w:sz="{size}" w:space="0" w:color="{color_hex}"/>
            <w:right w:val="single" w:sz="{size}" w:space="0" w:color="{color_hex}"/>
            <w:insideH w:val="single" w:sz="{size}" w:space="0" w:color="{color_hex}"/>
            <w:insideV w:val="single" w:sz="{size}" w:space="0" w:color="{color_hex}"/>
        </w:tblBorders>
        """
    )
    tbl_pr.append(borders)


def set_table_widths(table: docx.table.Table, widths: Sequence[float]) -> None:
    """Set table column widths for all rows."""
    table.autofit = False
    for row in table.rows:
        for idx, width in enumerate(widths):
            if idx < len(row.cells):
                set_cell_width(row.cells[idx], width)


def set_repeat_table_header(row: docx.table._Row) -> None:
    """Mark a table row as a repeating header row in Word."""
    tr_pr = row._tr.get_or_add_trPr()
    tbl_header = OxmlElement("w:tblHeader")
    tbl_header.set(qn("w:val"), "true")
    tr_pr.append(tbl_header)


def set_keep_with_next(paragraph: docx.text.paragraph.Paragraph) -> None:
    """Keep a paragraph with the next paragraph where supported by Word."""
    paragraph.paragraph_format.keep_with_next = True


def clear_cell(cell: docx.table._Cell) -> None:
    """Remove the default text content from a table cell."""
    for paragraph in cell.paragraphs:
        paragraph.clear()


def add_cell_text(
    cell: docx.table._Cell,
    text: str,
    bold: bool = False,
    color_hex: str = "222222",
    size: float = 9.0,
    font_name: str = "Arial",
    alignment: WD_ALIGN_PARAGRAPH = WD_ALIGN_PARAGRAPH.LEFT,
) -> None:
    """Add a single formatted text run to a cell."""
    clear_cell(cell)
    paragraph = cell.paragraphs[0]
    paragraph.alignment = alignment
    paragraph.paragraph_format.space_after = Pt(0)
    paragraph.paragraph_format.line_spacing = 1.08
    run = paragraph.add_run(text)
    run.bold = bold
    run.font.name = font_name
    run.font.size = Pt(size)
    run.font.color.rgb = hex_to_rgb(color_hex)
    cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER


def apply_row_text_style(
    row: docx.table._Row,
    bold: bool = False,
    color_hex: str = "222222",
    size: float = 9.0,
) -> None:
    """Apply font style to every paragraph run in a table row."""
    for cell in row.cells:
        for paragraph in cell.paragraphs:
            paragraph.paragraph_format.space_after = Pt(0)
            paragraph.paragraph_format.line_spacing = 1.08
            for run in paragraph.runs:
                run.bold = bold
                run.font.name = "Arial"
                run.font.size = Pt(size)
                run.font.color.rgb = hex_to_rgb(color_hex)


def configure_document(doc: docx.Document) -> None:
    """Configure page geometry, default styles, headings, and footers."""
    section = doc.sections[0]
    section.top_margin = Inches(0.72)
    section.bottom_margin = Inches(0.65)
    section.left_margin = Inches(0.72)
    section.right_margin = Inches(0.72)

    normal = doc.styles["Normal"]
    normal.font.name = "Arial"
    normal.font.size = Pt(10)
    normal.font.color.rgb = hex_to_rgb("202428")
    normal.paragraph_format.space_after = Pt(6)
    normal.paragraph_format.line_spacing = 1.08

    for level, size, color, before, after in [
        (1, 16, COLOR_NAVY, 14, 7),
        (2, 12.5, COLOR_BLUE, 10, 5),
        (3, 10.8, COLOR_MID_GRAY, 7, 3),
    ]:
        style = doc.styles[f"Heading {level}"]
        style.font.name = "Arial"
        style.font.size = Pt(size)
        style.font.bold = True
        style.font.color.rgb = hex_to_rgb(color)
        style.paragraph_format.space_before = Pt(before)
        style.paragraph_format.space_after = Pt(after)
        style.paragraph_format.keep_with_next = True

    footer = section.footer.paragraphs[0]
    footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
    footer.paragraph_format.space_before = Pt(2)
    footer.paragraph_format.space_after = Pt(0)
    run = footer.add_run(f"PayFlow Submission Summary | Prepared {PREPARED_DATE}")
    run.font.name = "Arial"
    run.font.size = Pt(8.5)
    run.font.color.rgb = hex_to_rgb(COLOR_MID_GRAY)


def add_heading(doc: docx.Document, text: str, level: int = 1) -> docx.text.paragraph.Paragraph:
    """Add a styled heading."""
    paragraph = doc.add_paragraph(text, style=f"Heading {level}")
    set_keep_with_next(paragraph)
    return paragraph


def add_body(doc: docx.Document, text: str, after: float = 6) -> docx.text.paragraph.Paragraph:
    """Add a normal body paragraph."""
    paragraph = doc.add_paragraph(text)
    paragraph.paragraph_format.space_after = Pt(after)
    paragraph.paragraph_format.line_spacing = 1.08
    return paragraph


def add_bullets(doc: docx.Document, items: Iterable[str], size: float = 9.8) -> None:
    """Add a compact bulleted list."""
    for item in items:
        paragraph = doc.add_paragraph(style="List Bullet")
        paragraph.paragraph_format.left_indent = Inches(0.2)
        paragraph.paragraph_format.space_after = Pt(2)
        paragraph.paragraph_format.line_spacing = 1.05
        run = paragraph.add_run(item)
        run.font.name = "Arial"
        run.font.size = Pt(size)


def add_code_block(doc: docx.Document, lines: Sequence[str]) -> None:
    """Add a shaded monospace command block."""
    table = doc.add_table(rows=1, cols=1)
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(table, "CBD5E1", "4")
    cell = table.cell(0, 0)
    set_cell_shading(cell, "F8FAFC")
    set_cell_margins(cell, top=120, bottom=120, left=180, right=180)
    clear_cell(cell)
    paragraph = cell.paragraphs[0]
    paragraph.paragraph_format.space_after = Pt(0)
    for index, line in enumerate(lines):
        if index:
            paragraph.add_run("\n")
        run = paragraph.add_run(line)
        run.font.name = "Courier New"
        run.font.size = Pt(8.3)
        run.font.color.rgb = hex_to_rgb("1F2937")


def add_callout(
    doc: docx.Document,
    title: str,
    body: str,
    fill_color: str,
    accent_color: str,
) -> None:
    """Add a one-cell callout with a bold title and body."""
    table = doc.add_table(rows=1, cols=1)
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(table, accent_color, "6")
    cell = table.cell(0, 0)
    set_cell_shading(cell, fill_color)
    set_cell_margins(cell, top=150, bottom=150, left=180, right=180)
    clear_cell(cell)

    title_para = cell.paragraphs[0]
    title_para.paragraph_format.space_after = Pt(4)
    title_run = title_para.add_run(title)
    title_run.bold = True
    title_run.font.name = "Arial"
    title_run.font.size = Pt(10.2)
    title_run.font.color.rgb = hex_to_rgb(accent_color)

    body_para = cell.add_paragraph()
    body_para.paragraph_format.space_after = Pt(0)
    body_para.paragraph_format.line_spacing = 1.08
    body_run = body_para.add_run(body)
    body_run.font.name = "Arial"
    body_run.font.size = Pt(9.2)
    body_run.font.color.rgb = hex_to_rgb("202428")


def add_styled_table(
    doc: docx.Document,
    headers: Sequence[str],
    rows: Sequence[Sequence[str]],
    widths: Sequence[float],
    font_size: float = 8.7,
    header_fill: str = COLOR_NAVY,
    repeat_header: bool = True,
) -> docx.table.Table:
    """Add a table with a navy header, light borders, wrapping text, and fixed widths."""
    table = doc.add_table(rows=1, cols=len(headers))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(table)

    header_row = table.rows[0]
    if repeat_header:
        set_repeat_table_header(header_row)
    for idx, header in enumerate(headers):
        cell = header_row.cells[idx]
        set_cell_shading(cell, header_fill)
        set_cell_margins(cell, top=120, bottom=120, left=120, right=120)
        add_cell_text(cell, header, bold=True, color_hex=COLOR_WHITE, size=8.8)

    for row_idx, row_values in enumerate(rows):
        row = table.add_row()
        fill = COLOR_LIGHT_GRAY if row_idx % 2 else COLOR_WHITE
        for col_idx, value in enumerate(row_values):
            cell = row.cells[col_idx]
            set_cell_shading(cell, fill)
            set_cell_margins(cell, top=110, bottom=110, left=120, right=120)
            add_cell_text(cell, value, color_hex="202428", size=font_size)
        apply_row_text_style(row, size=font_size)

    set_table_widths(table, widths)
    paragraph = doc.add_paragraph()
    paragraph.paragraph_format.space_after = Pt(2)
    return table


def add_kpi_strip(doc: docx.Document) -> None:
    """Add a compact key-metrics strip for the cover page."""
    headers = ["Stages", "Sources", "Outputs", "Features", "Tests", "Scale Target"]
    values = ["6", "6", "6", "21", "153 passing", "50M txns/day"]
    table = doc.add_table(rows=2, cols=len(headers))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(table, "CBD5E1", "4")
    for idx, header in enumerate(headers):
        header_cell = table.cell(0, idx)
        value_cell = table.cell(1, idx)
        set_cell_shading(header_cell, COLOR_NAVY)
        set_cell_shading(value_cell, COLOR_LIGHT_BLUE)
        set_cell_margins(header_cell, 110, 90, 80, 80)
        set_cell_margins(value_cell, 130, 130, 80, 80)
        add_cell_text(header_cell, header, bold=True, color_hex=COLOR_WHITE, size=8.0, alignment=WD_ALIGN_PARAGRAPH.CENTER)
        add_cell_text(value_cell, values[idx], bold=True, color_hex=COLOR_NAVY, size=9.0, alignment=WD_ALIGN_PARAGRAPH.CENTER)
    set_table_widths(table, [1.15, 1.15, 1.15, 1.15, 1.3, 1.55])


def add_cover(doc: docx.Document) -> None:
    """Add the submission cover page."""
    spacer = doc.add_paragraph()
    spacer.paragraph_format.space_after = Pt(34)

    eyebrow = doc.add_paragraph()
    eyebrow.alignment = WD_ALIGN_PARAGRAPH.CENTER
    eyebrow.paragraph_format.space_after = Pt(7)
    run = eyebrow.add_run("FINAL TECHNICAL SUBMISSION")
    run.font.name = "Arial"
    run.font.size = Pt(9)
    run.font.bold = True
    run.font.color.rgb = hex_to_rgb(COLOR_BLUE)

    title = doc.add_paragraph()
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    title.paragraph_format.space_after = Pt(6)
    title_run = title.add_run("PayFlow Financial Transaction Analytics")
    title_run.font.name = "Arial"
    title_run.font.size = Pt(22)
    title_run.font.bold = True
    title_run.font.color.rgb = hex_to_rgb(COLOR_NAVY)

    subtitle = doc.add_paragraph()
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    subtitle.paragraph_format.space_after = Pt(24)
    subtitle_run = subtitle.add_run("Fraud Detection, Compliance Reporting, and Data Quality Pipeline")
    subtitle_run.font.name = "Arial"
    subtitle_run.font.size = Pt(13)
    subtitle_run.font.color.rgb = hex_to_rgb(COLOR_MID_GRAY)

    add_kpi_strip(doc)

    doc.add_paragraph().paragraph_format.space_after = Pt(22)

    meta_rows = [
        ("Candidate resource prefix", "user2"),
        ("Prepared date", PREPARED_DATE),
        ("Primary stack", "Python 3.10+, PySpark 3.5.x, AWS Glue 4.0, S3, Glue Catalog, Athena, CloudWatch"),
        ("Quality status", "153 tests reported passing across unit, integration, SQL, Terraform, and AWS-focused checks"),
        ("Submission artifact", "docs/submission_summary.docx"),
    ]
    add_styled_table(
        doc,
        ["Field", "Value"],
        meta_rows,
        [2.0, 5.35],
        font_size=9.0,
        header_fill=COLOR_BLUE,
        repeat_header=False,
    )

    add_callout(
        doc,
        "Scope",
        (
            "This summary packages the completed local and AWS-capable PayFlow pipeline. "
            "It focuses on implementation, architecture, data quality, operations, and scale assumptions."
        ),
        COLOR_LIGHT_GREEN,
        COLOR_GREEN,
    )

    doc.add_page_break()


def add_document_map(doc: docx.Document) -> None:
    """Add a static document map to improve navigation."""
    add_heading(doc, "Document Map", 1)
    rows = [
        ("1", "Executive Summary", "What was delivered and why it meets the assignment."),
        ("2", "Architecture Overview", "Six-stage pipeline, data flow, and storage layout."),
        ("3", "Stage Inventory", "Inputs, outputs, and responsibilities by stage."),
        ("4", "Design Decisions", "Financial precision, SCD2, windows, quarantine, config, and idempotency."),
        ("5", "AWS Resource Inventory", "S3, Glue, Catalog, crawler, monitoring, orchestration, and Terraform notes."),
        ("6", "Run and Test Instructions", "Local and AWS commands needed to reproduce execution."),
        ("7", "Data Quality Approach", "DQ checks, quarantine, metrics persistence, and monitoring."),
        ("8", "Fraud Features and Analytics", "Feature groups, insights, and compliance signals."),
        ("9", "Scalability and Operations", "50M/day capacity plan, storage, partitioning, joins, and SLA controls."),
        ("10", "Final Submission Checklist", "Repository deliverables and verification status."),
    ]
    add_styled_table(doc, ["#", "Section", "Purpose"], rows, [0.55, 2.3, 4.5], font_size=8.8)


def add_executive_summary(doc: docx.Document) -> None:
    """Add executive summary content."""
    add_heading(doc, "1. Executive Summary", 1)
    add_body(
        doc,
        (
            "PayFlow is a production-oriented financial transaction analytics and fraud detection pipeline. "
            "The implementation ingests six source systems, enforces explicit PySpark schemas, applies data quality "
            "controls, resolves historical dimensions, normalizes currencies to USD, computes fraud-oriented features, "
            "creates daily aggregate and analytics datasets, and exports compliance and data quality outputs."
        ),
    )
    add_body(
        doc,
        (
            "The project is intentionally dual-mode. The same business logic runs locally from configuration-backed "
            "paths and on AWS Glue through thin Glue wrapper scripts. Environment-specific path changes are isolated in "
            "configuration, while Spark session settings, feature windows, compliance thresholds, and DQ tolerances remain "
            "tunable without rewriting job code."
        ),
    )

    rows = [
        ("Language and engine", "Python 3.10+ with PySpark 3.5.x; Glue execution targets AWS Glue 4.0."),
        ("Storage and catalog", "S3 landing, staged, output, and quarantine zones; Glue Catalog tables for Athena access."),
        ("Data contracts", "Explicit StructType schemas for every source. No schema inference is required for ingestion."),
        ("Financial correctness", "DecimalType(18,2) for money and DecimalType(10,6) for exchange rates."),
        ("Feature output", "Twenty-one velocity, behavioral, device, merchant, and corridor features for fraud analytics."),
        ("Verification", "153 tests reported passing; tests cover libraries, jobs, SQL validation, Terraform, and E2E flows."),
    ]
    add_styled_table(doc, ["Area", "Submission Detail"], rows, [2.0, 5.35], font_size=8.9)


def add_architecture_overview(doc: docx.Document) -> None:
    """Add architecture overview with data flow."""
    add_heading(doc, "2. Architecture Overview", 1)
    add_body(
        doc,
        (
            "The solution uses a linear six-stage processing model. Each stage reads from a stable input location, writes "
            "a well-defined Parquet output, and records DQ metrics for its own processing step. This keeps stages "
            "independently rerunnable and reduces the blast radius of failures."
        ),
    )

    flow_rows = [
        ("Raw inputs", "transactions, users, merchants, devices, exchange rates, fraud labels"),
        ("Stage 1", "schema enforcement, source validation, duplicate detection, and quarantine routing"),
        ("Stage 2", "SCD2 dimension checks, current-version validation, and exchange-rate anomaly detection"),
        ("Stage 3", "point-in-time enrichment, left joins, currency conversion, and fraud label attachment"),
        ("Stage 4", "rolling velocity windows, behavioral features, risk indicators, and partitioned enriched output"),
        ("Stage 5", "user daily aggregates, merchant daily aggregates, and fraud analytics output"),
        ("Stage 6", "AML alerts, reconciliation report, consolidated DQ metrics, and human-readable DQ CSV"),
        ("Consumption", "Glue Catalog and crawler expose final outputs to Athena and BI workloads"),
    ]
    add_styled_table(doc, ["Flow Step", "Data Movement"], flow_rows, [1.65, 5.7], font_size=8.8)

    add_heading(doc, "Primary Storage Layout", 2)
    rows = [
        ("raw", "Raw source files", "./sample_data locally; s3://user2-payflow-pipeline/raw in Glue config"),
        ("staged", "Clean stage outputs", "./output/staged locally; s3://user2-payflow-pipeline/staged in Glue config"),
        ("output", "Analytics-ready outputs", "./output locally; s3://user2-payflow-pipeline/output in Glue config"),
        ("quarantine", "Invalid or suspicious records", "./output/quarantine locally; s3://user2-payflow-pipeline/quarantine"),
    ]
    add_styled_table(doc, ["Zone", "Purpose", "Configured Paths"], rows, [1.15, 2.1, 4.1], font_size=8.4)


def add_stage_inventory(doc: docx.Document) -> None:
    """Add detailed stage inventory."""
    add_heading(doc, "3. Stage Inventory", 1)
    rows = [
        (
            "1",
            "src/jobs/stage1_ingestion.py",
            "Raw JSON source folders",
            (
                "Applies explicit schemas, validates null keys/currency/rates, detects duplicates, writes clean staged "
                "Parquet and appends quarantine records for null keys, invalid currency, duplicate transactions, and "
                "invalid exchange rates."
            ),
            "staged transactions, users, merchants, devices, fraud labels, exchange rates; stage1 DQ report",
        ),
        (
            "2",
            "src/jobs/stage2_dimensions.py",
            "Stage 1 staged dimensions and rates",
            (
                "Checks SCD2 overlap, single-current, valid-range, and monotonic-start rules for users and merchants; "
                "flags anomalous exchange-rate changes using configured deviation tolerance."
            ),
            "output/dimensions/* and stage2 DQ report",
        ),
        (
            "3",
            "src/jobs/stage3_enrichment.py",
            "Staged transactions and processed dimensions",
            (
                "Uses SCD2 point-in-time joins, left joins all dimensions, resolves exchange rates, derives amount_usd, "
                "and records missing dimension or missing exchange-rate checks."
            ),
            "output/enriched_transactions intermediate and stage3 DQ report",
        ),
        (
            "4",
            "src/jobs/stage4_features.py",
            "Stage 3 enriched transactions",
            (
                "Computes velocity, behavioral, and risk features with RANGE windows and configured thresholds. "
                "Partitions final enriched transactions by txn_date and source_country."
            ),
            "output/enriched_transactions and stage4 DQ report",
        ),
        (
            "5",
            "src/jobs/stage5_aggregation.py",
            "Feature-enriched transactions",
            (
                "Builds user daily aggregates, merchant daily aggregates, and a fraud analytics dataset. "
                "Uses coalesced writes and partitioning for query efficiency."
            ),
            "user_daily_agg, merchant_daily_agg, fraud_analytics, and stage5 DQ report",
        ),
        (
            "6",
            "src/jobs/stage6_output.py",
            "Feature-enriched transactions and stage DQ reports",
            (
                "Generates AML alerts, daily reconciliation, consolidated DQ metrics, and a human-readable DQ CSV. "
                "Rules include large transaction, structuring, high-risk country, and unusual pattern detection."
            ),
            "compliance outputs, data_quality_metrics, data_quality_summary.csv, and stage6 DQ report",
        ),
    ]
    add_styled_table(
        doc,
        ["Stage", "Module", "Input", "Core Responsibility", "Output"],
        rows,
        [0.55, 1.45, 1.35, 2.5, 1.5],
        font_size=7.7,
    )

    add_heading(doc, "Output Datasets", 2)
    output_rows = [
        ("enriched_transactions", "Parquet", "txn_date, source_country", "Transaction facts with dimensions, USD amount, and risk features."),
        ("user_daily_agg", "Parquet", "agg_date", "User-level daily volume, counts, failures, success rate, and fraud-rate metrics."),
        ("merchant_daily_agg", "Parquet", "agg_date", "Merchant-level daily payment, decline, refund, chargeback, and volume metrics."),
        ("fraud_analytics", "Parquet", "txn_date", "Labeled transactions and high-risk unlabeled records for analytics and model development."),
        ("compliance/aml_suspicious_activity", "Parquet", "txn_date", "Large-transaction, structuring, high-risk-country, and unusual-pattern alerts."),
        ("compliance/data_quality_metrics", "Parquet", "none", "Consolidated DQ metrics from all pipeline stages."),
    ]
    add_styled_table(doc, ["Dataset", "Format", "Partitioning", "Purpose"], output_rows, [2.05, 0.8, 1.35, 3.15], font_size=8.2)


def add_design_decisions(doc: docx.Document) -> None:
    """Add implementation design decisions."""
    add_heading(doc, "4. Design Decisions", 1)
    rows = [
        (
            "Configuration over hardcoding",
            (
                "Environment paths, feature windows, compliance thresholds, country lists, anomaly tolerances, and Spark "
                "settings are read from YAML configuration and passed into functions."
            ),
            "Supports local and Glue execution without changing business logic.",
        ),
        (
            "Explicit schemas",
            "All source readers apply StructType schemas from src/lib/schemas.py. Schema inference is avoided.",
            "Prevents silent type drift and makes source changes fail visibly.",
        ),
        (
            "Decimal financial types",
            "Monetary values use DecimalType(18,2); exchange rates use DecimalType(10,6).",
            "Avoids IEEE 754 rounding errors in financial calculations.",
        ),
        (
            "SCD2 point-in-time joins",
            (
                "Join condition is inclusive on valid_from and exclusive on valid_to. Null valid_to is treated as current "
                "with a far-future comparison sentinel, while output columns remain semantically null where appropriate."
            ),
            "Ensures transactions are enriched with the correct historical user and merchant versions.",
        ),
        (
            "Currency fallback logic",
            (
                "Rate selection uses the latest hourly rate at or before the transaction hour, falls back to daily rate, "
                "then previous-day latest rate; USD is native rate 1.0."
            ),
            "Provides deterministic USD normalization while still surfacing missing rates via DQ.",
        ),
        (
            "RANGE windows for time features",
            "Velocity and AML structuring logic use seconds-based rangeBetween windows rather than positional rowsBetween.",
            "Preserves actual time semantics even when transaction density varies.",
        ),
        (
            "Left joins and quarantine",
            "Dimension gaps do not drop fact records. Bad source records are routed to quarantine outputs.",
            "Preserves auditability and prevents silent data loss.",
        ),
        (
            "Idempotent stages",
            "Primary analytics outputs use overwrite writes while quarantine and DQ reports append where historical review is useful.",
            "Stages can be rerun independently with predictable outputs.",
        ),
    ]
    add_styled_table(doc, ["Decision", "Implementation", "Reason"], rows, [1.6, 3.25, 2.5], font_size=7.9)

    add_callout(
        doc,
        "Financial correctness rule",
        (
            "The implementation intentionally avoids DoubleType and FloatType for amounts and rates. "
            "All money movement is represented with deterministic decimal precision."
        ),
        COLOR_LIGHT_BLUE,
        COLOR_BLUE,
    )


def add_aws_inventory(doc: docx.Document) -> None:
    """Add AWS resource inventory and deployment naming notes."""
    add_heading(doc, "5. AWS Resource Inventory", 1)
    add_body(
        doc,
        (
            "The runtime deployment path uses the candidate prefix user2 and a single project bucket with raw, staged, "
            "output, quarantine, scripts, and temp prefixes. Terraform modules are also included for a more isolated "
            "multi-bucket deployment model."
        ),
    )

    runtime_rows = [
        ("user2-payflow-pipeline", "S3 bucket", "Runtime bucket used by production.yaml and scratch/deploy_glue.py."),
        ("s3://user2-payflow-pipeline/raw", "S3 prefix", "Raw source landing zone."),
        ("s3://user2-payflow-pipeline/staged", "S3 prefix", "Clean staged Parquet outputs from ingestion."),
        ("s3://user2-payflow-pipeline/output", "S3 prefix", "Final analytics, aggregate, compliance, and DQ outputs."),
        ("s3://user2-payflow-pipeline/quarantine", "S3 prefix", "Bad or suspicious records retained for audit."),
        ("user2_payflow_db", "Glue database", "Runtime Glue Catalog database created by the deployment script."),
        ("user2_payflow_database", "Glue database", "Alternate database name aligned to Terraform and IAM naming."),
        ("user2-output-crawler", "Glue crawler", "Indexes s3://user2-payflow-pipeline/output/ for Athena queries."),
    ]
    add_styled_table(doc, ["Resource", "Type", "Purpose"], runtime_rows, [2.35, 1.3, 3.7], font_size=8.1)

    add_heading(doc, "Glue Jobs", 2)
    job_rows = [
        ("user2-stage1-ingestion", "glue_stage1.py", "Raw ingestion and staged writes"),
        ("user2-stage2-dimensions", "glue_stage2.py", "SCD2 validation and dimension preparation"),
        ("user2-stage3-enrichment", "glue_stage3.py", "Point-in-time enrichment and currency conversion"),
        ("user2-stage4-features", "glue_stage4.py", "Fraud feature engineering"),
        ("user2-stage5-aggregation", "glue_stage5.py", "User, merchant, and fraud analytics outputs"),
        ("user2-stage6-output", "glue_stage6.py", "AML, reconciliation, and consolidated DQ outputs"),
    ]
    add_styled_table(doc, ["Job Name", "Wrapper", "Responsibility"], job_rows, [2.25, 1.55, 3.55], font_size=8.3)

    add_heading(doc, "Terraform and Monitoring Resources", 2)
    infra_rows = [
        ("S3 module", "user2-payflow-raw, staged, output, quarantine", "Versioning, SSE-S3 encryption, and lifecycle policies."),
        ("Glue module", "user2-payflow-stage1-ingestion through stage6-output", "Glue 4.0 jobs, G.2X workers, and Catalog tables."),
        ("IAM module", "user2-glue-execution-role", "S3, Glue Catalog, and CloudWatch permissions scoped to project resources."),
        ("Monitoring module", "user2-payflow-alerts", "SNS topic for Glue job failure, SLA, and DQ failure alarms."),
        ("CloudWatch dashboard", "user2-payflow-analytics-dashboard", "Glue failed-job and execution-time metrics."),
        ("Step Functions", "user2-payflow-analytics-pipeline", "Sequential orchestration with a Stage 1 DQ gate and SNS failure path."),
    ]
    add_styled_table(doc, ["Area", "Resource Names", "Notes"], infra_rows, [1.55, 2.35, 3.45], font_size=8.1)


def add_run_instructions(doc: docx.Document) -> None:
    """Add local and AWS run instructions."""
    add_heading(doc, "6. Instructions to Run and Test", 1)
    add_heading(doc, "Local Setup and Test Commands", 2)
    add_code_block(
        doc,
        [
            "py -3.10 -m pip install -r requirements.txt",
            "$env:PYTHONPATH = \".\"",
            "py -3.10 -m pytest -v",
            "py -3.10 -m pytest --cov=src/lib --cov=src/jobs --cov-report=term-missing",
        ],
    )
    add_body(
        doc,
        (
            "The latest stated verification status for this submission is 153 passing tests. The command block above is "
            "included for reproducibility and reviewer use."
        ),
        after=4,
    )

    add_heading(doc, "Local Pipeline Execution", 2)
    add_code_block(
        doc,
        [
            "$env:PYTHONPATH = \".\"",
            "py -3.10 src/jobs/stage1_ingestion.py",
            "py -3.10 src/jobs/stage2_dimensions.py",
            "py -3.10 src/jobs/stage3_enrichment.py",
            "py -3.10 src/jobs/stage4_features.py",
            "py -3.10 src/jobs/stage5_aggregation.py",
            "py -3.10 src/jobs/stage6_output.py",
        ],
    )

    add_heading(doc, "AWS Provisioning and Glue Execution", 2)
    add_code_block(
        doc,
        [
            "cd terraform",
            "terraform init",
            "terraform plan",
            "terraform apply -auto-approve",
            "cd ..",
            "py -3.10 scratch/deploy_glue.py",
            "aws glue start-job-run --job-name user2-stage1-ingestion --profile interview",
            "aws glue start-job-run --job-name user2-stage2-dimensions --profile interview",
            "aws glue start-job-run --job-name user2-stage3-enrichment --profile interview",
            "aws glue start-job-run --job-name user2-stage4-features --profile interview",
            "aws glue start-job-run --job-name user2-stage5-aggregation --profile interview",
            "aws glue start-job-run --job-name user2-stage6-output --profile interview",
            "aws glue start-crawler --name user2-output-crawler --profile interview",
        ],
    )
    add_body(
        doc,
        (
            "After the crawler completes, final datasets can be queried from Athena through the Glue Catalog database. "
            "The analysis/queries directory contains Q1-Q12 SQL used to validate daily volume, corridors, velocity, "
            "device risk, structuring, and high-risk-country patterns."
        ),
    )


def add_data_quality(doc: docx.Document) -> None:
    """Add DQ strategy, checks, and thresholds."""
    add_heading(doc, "7. Data Quality Approach", 1)
    add_body(
        doc,
        (
            "Data quality is implemented as an explicit pipeline concern rather than a downstream audit only. Each stage "
            "records structured DataQualityResult rows with check name, source table, records checked, records failed, "
            "pass rate, threshold, status, and run timestamp."
        ),
    )

    rows = [
        ("Completeness", "null_txn_id, null_user_id, missing dimension fields", "Primary identifiers must be present; missing enrichment is flagged."),
        ("Uniqueness", "duplicate_txn_id and potential duplicate detection", "Duplicate source facts are routed to quarantine or flagged."),
        ("Validity", "currency whitelist, exchange_rate > 0, rate_hour in 0-23", "Bad currencies and invalid exchange rates do not silently pass."),
        ("Referential integrity", "orphan_merchant_id, orphan_user_id, missing dimensions", "Left joins preserve facts while warnings identify dimensional gaps."),
        ("SCD2 integrity", "overlaps, single current version, valid ranges, monotonic starts", "Historical dimensions remain usable for point-in-time enrichment."),
        ("Anomalies", "exchange-rate deviation, unusual AML patterns", "Configured anomaly tolerances and AML rules surface unusual records."),
        ("Freshness and SLA", "freshness_max_hours and 4-hour CloudWatch SLA alarm", "Operational monitoring catches stale data and long-running jobs."),
    ]
    add_styled_table(doc, ["DQ Dimension", "Examples", "Outcome"], rows, [1.45, 2.35, 3.55], font_size=8.1)

    add_heading(doc, "Configured Thresholds", 2)
    threshold_rows = [
        ("null_threshold_pct", "0.0", "No nulls tolerated for required fields."),
        ("freshness_max_hours", "4", "Maximum source/data freshness age target."),
        ("anomaly_deviation_pct", "0.10", "Ten percent anomaly deviation threshold."),
        ("exchange_rate_deviation_pct", "0.10", "Exchange-rate anomaly flag threshold."),
        ("duplicate_txn_window_seconds", "60", "Potential duplicate transaction lookback window."),
        ("aml_threshold_usd", "10000", "Large transaction and structuring threshold."),
        ("structuring_min_txn_count", "3", "Minimum count for structuring detection."),
        ("structuring_window_hours", "24", "Rolling compliance window for structuring."),
    ]
    add_styled_table(doc, ["Config Key", "Value", "Purpose"], threshold_rows, [2.15, 0.85, 4.35], font_size=8.2)

    add_callout(
        doc,
        "Quarantine policy",
        (
            "The pipeline prefers quarantine over rejection. Invalid rows are written to categorized quarantine paths, "
            "while DQ metrics preserve a numeric audit trail for every stage."
        ),
        COLOR_LIGHT_AMBER,
        COLOR_AMBER,
    )


def add_features_and_insights(doc: docx.Document) -> None:
    """Add feature and analytics summary."""
    add_heading(doc, "8. Fraud Features and Analytics", 1)
    add_body(
        doc,
        (
            "Stage 4 produces twenty-one fraud and risk signals grouped into rolling velocity, behavioral change, device, "
            "merchant, user, and corridor features. The implementation uses configured time windows and preserves nulls "
            "for first-time features where null is semantically correct."
        ),
    )

    feature_rows = [
        ("Velocity", "txn_count_1h, txn_count_24h, txn_count_7d; txn_amount_1h, txn_amount_24h", "Detects bursts, bot-like activity, and high short-window exposure."),
        ("Merchant/device diversity", "unique_merchants_24h, unique_countries_24h, unique_devices_7d", "Surfaces sudden breadth changes in merchant, geography, or device usage."),
        ("Behavioral", "time_since_last_txn, amount_vs_avg_30d, is_new_device, is_new_merchant, is_new_country", "Captures user behavior shifts and first-seen entities."),
        ("Risk indicators", "merchant_risk_score, device risk weights, high_risk_mcc, cross_border_flag", "Combines known risk dimensions with country and MCC signals."),
        ("Fraud analytics", "fraud_label, anomaly_score, user/device/merchant risk components", "Creates a focused dataset for fraud review and model development."),
    ]
    add_styled_table(doc, ["Feature Group", "Representative Features", "Fraud Value"], feature_rows, [1.35, 3.1, 2.9], font_size=8.0)

    add_heading(doc, "SQL Insight Highlights", 2)
    insight_rows = [
        ("Daily volume", "14 payments on 2024-01-15 and 14 on 2024-01-16.", "Count was flat; USD volume declined about 7.5 percent on day two."),
        ("Top corridor", "US -> MX had 4 transactions totaling $37,000.", "Strong remittance corridor requiring careful AML and corridor monitoring."),
        ("Cross-border risk", "Cross-border average ticket was about 22.6x domestic.", "Cross-border flows had lower success and higher fraud rates in sample labels."),
        ("Predictive signals", "24h amount, user risk score, and device risk score separated fraud from non-fraud.", "These are the strongest immediate feature candidates for scoring."),
        ("Structuring alert", "USR-004 made 4 sub-$10k transactions totaling $37,000 in about 5 minutes.", "Detected likely structuring under AML rules."),
        ("High-risk country", "RU transaction on 2024-01-16 totaled $12,500.", "Ticket size was 5.08x the daily platform average and routed for review."),
    ]
    add_styled_table(doc, ["Topic", "Observation", "Interpretation"], insight_rows, [1.35, 2.95, 3.05], font_size=8.0)


def add_scalability(doc: docx.Document) -> None:
    """Add scalability and operations notes."""
    add_heading(doc, "9. Scalability and Operations", 1)
    add_body(
        doc,
        (
            "The production sizing target is 50 million transactions per day. The design emphasizes partition pruning, "
            "small-dimension broadcast joins, bucketing for large user joins, Spark AQE, and CloudWatch SLA monitoring."
        ),
    )

    scale_rows = [
        ("Raw input", "50M txns/day * 1 KB", "About 50 GB raw data per day."),
        ("Enriched output", "About 3 KB per enriched row before compression", "About 150 GB/day uncompressed; roughly 50 GB/day with Snappy Parquet."),
        ("Annual storage", "Raw + enriched + rollups", "About 40 TB/year active; budget about 55 TB/year with replication/versioning."),
        ("Compute", "Stage 4 feature engineering on 20 G.2X Glue workers", "Recommended capacity for 30-day windows; about 45-minute daily run target."),
        ("SLA", "4-hour job-duration threshold", "CloudWatch SLA alarms trigger when Glue execution exceeds 14,400 seconds."),
    ]
    add_styled_table(doc, ["Area", "Assumption", "Estimate / Control"], scale_rows, [1.45, 2.55, 3.35], font_size=8.2)

    add_heading(doc, "Performance Strategy", 2)
    add_bullets(
        doc,
        [
            "Partition enriched_transactions by txn_date and source_country to align with common daily and corridor filters.",
            "Partition user_daily_agg and merchant_daily_agg by agg_date for daily rollup queries.",
            "Bucket enriched transactions and user dimensions by user_id into 256 buckets for user joins and windows.",
            "Broadcast small dimensions such as merchants and exchange rates to avoid unnecessary large fact shuffles.",
            "Use sort-merge joins for larger user dimensions and enable Adaptive Query Execution to handle skew.",
            "Coalesce before writes to reduce small files, while preserving enough parallelism for downstream reads.",
        ],
        size=9.2,
    )

    add_heading(doc, "Operational Controls", 2)
    ops_rows = [
        ("Monitoring", "CloudWatch dashboard for Glue job failures and execution time."),
        ("Alerting", "SNS topic user2-payflow-alerts for job failure, DQ failure, and SLA violations."),
        ("Backfills", "Run stages independently after clearing affected destination partitions and setting date range overrides."),
        ("Security", "SSE-S3 encryption, versioned buckets, scoped IAM role, and project-prefixed Glue resources."),
        ("Catalog", "Crawler updates output tables so Athena can query partitioned final datasets."),
    ]
    add_styled_table(doc, ["Control", "Implementation"], ops_rows, [1.35, 6.0], font_size=8.5)


def add_submission_checklist(doc: docx.Document) -> None:
    """Add final checklist and repository documentation inventory."""
    add_heading(doc, "10. Final Submission Checklist", 1)
    rows = [
        ("Pipeline stages", "Complete", "Six idempotent PySpark stages under src/jobs."),
        ("Reusable libraries", "Complete", "Schemas, DQ engine, SCD2 handler, currency converter, feature engine, and utilities."),
        ("Configuration", "Complete", "feature_config.yaml plus local and production environment path configs."),
        ("Testing", "153 passing", "Latest stated suite status: all 153 tests passing."),
        ("Documentation", "Complete", "Architecture, data dictionary, feature documentation, runbook, scaling analysis, and insights."),
        ("AWS assets", "Complete", "Glue wrappers, deployment script, Terraform modules, Step Functions state machine, and monitoring resources."),
        ("Analytics", "Complete", "Q1-Q12 SQL files and result summaries in analysis/."),
        ("Generated summary", "Complete", "docs/submission_summary.docx."),
    ]
    add_styled_table(doc, ["Item", "Status", "Evidence"], rows, [1.7, 1.1, 4.55], font_size=8.4)

    add_heading(doc, "Repository Documentation Included", 2)
    docs_rows = [
        ("ARCHITECTURE.md", "System design, data flow, design choices, security, and compliance controls."),
        ("docs/data_dictionary.md", "Columns, types, partitions, and business rules for the six output datasets."),
        ("docs/feature_documentation.md", "Fraud feature definitions, formulas, ranges, and interpretation notes."),
        ("docs/runbook.md", "Local execution, AWS deployment, backfill, troubleshooting, and monitoring guidance."),
        ("docs/scaling_analysis.md", "Production sizing, storage estimates, DPU plan, partitioning, bucketing, and AQE strategy."),
        ("analysis/INSIGHTS.md", "Findings from Q1-Q12 analytics queries, including fraud and AML observations."),
    ]
    add_styled_table(doc, ["Document", "Purpose"], docs_rows, [2.25, 5.1], font_size=8.4)

    add_callout(
        doc,
        "Reviewer note",
        (
            "The project is packaged so the reviewer can validate locally with pytest, run stages against sample data, "
            "or deploy the same code path to Glue using the provided wrappers and deployment scripts."
        ),
        COLOR_LIGHT_BLUE,
        COLOR_BLUE,
    )


def build_document() -> docx.Document:
    """Build the complete submission summary document."""
    doc = docx.Document()
    configure_document(doc)

    add_cover(doc)
    add_document_map(doc)
    doc.add_page_break()

    add_executive_summary(doc)
    add_architecture_overview(doc)
    doc.add_page_break()

    add_stage_inventory(doc)
    doc.add_page_break()

    add_design_decisions(doc)
    doc.add_page_break()

    add_aws_inventory(doc)
    doc.add_page_break()

    add_run_instructions(doc)
    doc.add_page_break()

    add_data_quality(doc)
    doc.add_page_break()

    add_features_and_insights(doc)
    doc.add_page_break()

    add_scalability(doc)
    doc.add_page_break()

    add_submission_checklist(doc)

    # Preserve one portrait section only. This avoids renderer-specific issues with mixed geometry.
    for section in doc.sections:
        section.start_type = WD_SECTION_START.NEW_PAGE

    return doc


def main() -> None:
    """Generate the DOCX file."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    doc = build_document()
    doc.save(OUTPUT_PATH)
    LOGGER.info("Generated %s", OUTPUT_PATH)


if __name__ == "__main__":
    main()
