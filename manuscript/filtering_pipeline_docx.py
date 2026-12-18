from pathlib import Path

from docx import Document
from docx.enum.section import WD_ORIENT
from docx.enum.table import (
    WD_CELL_VERTICAL_ALIGNMENT,
    WD_ROW_HEIGHT_RULE,
    WD_TABLE_ALIGNMENT,
)
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

from corpus_composition_docx import (
    _add_font_metadata,
    _prevent_split,
    _repeat_header,
    _set_borders,
    _set_margins,
    _set_text,
)

CAPTION = "Table 3. Acquisition, conversion, and filtering outcomes by corpus layer."
HEADERS = ["Layer", "Measure", "Count"]
COLUMN_WIDTHS = [0.47, 4.83, 0.97]


def _validated_rows(rows, layer_break):
    rows = list(rows)
    for row in rows:
        if row is None or row is layer_break:
            continue
        if len(row) != len(HEADERS):
            raise ValueError("Every table row must contain three cells")
    if not rows or all(row is None or row is layer_break for row in rows):
        raise ValueError("Expected at least one data row")
    return rows


def _measure_style(text):
    if text.startswith("\u200b"):
        return text.removeprefix("\u200b"), 0, True
    if text.startswith("  ↳ "):
        return text[4:], 18, True
    if text.startswith("    "):
        return text[4:], 28, True
    if text.startswith("↳ "):
        return text[2:], 10, False
    return text, 0, False


def write_filtering_pipeline_docx(rows, layer_break, output_path):
    """Write the notebook's combined filtering-pipeline table as a styled DOCX."""
    rows = _validated_rows(rows, layer_break)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    document = Document()
    section = document.sections[0]
    section.orientation = WD_ORIENT.PORTRAIT
    section.page_width = Inches(8.268)
    section.page_height = Inches(11.694)
    section.top_margin = Inches(1)
    section.bottom_margin = Inches(1)
    section.left_margin = Inches(1)
    section.right_margin = Inches(1)

    normal = document.styles["Normal"]
    normal.font.name = "TisaPro-Light"
    normal.font.size = Pt(9)
    normal.paragraph_format.space_after = Pt(0)
    normal.paragraph_format.line_spacing = 1.0

    table = document.add_table(rows=len(rows) + 3, cols=len(HEADERS))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    layout = OxmlElement("w:tblLayout")
    layout.set(qn("w:type"), "fixed")
    table._tbl.tblPr.append(layout)

    widths = [Inches(value) for value in COLUMN_WIDTHS]
    for index, width in enumerate(widths):
        table.columns[index].width = width
    for row in table.rows:
        _prevent_split(row)
        for index, cell in enumerate(row.cells):
            cell.width = widths[index]
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
            _set_margins(cell, top=25, start=60, bottom=25, end=60)
            _set_borders(
                cell,
                top={"val": "nil"},
                left={"val": "nil"},
                bottom={"val": "nil"},
                right={"val": "nil"},
            )

    caption = table.rows[0].cells[0]
    for cell in table.rows[0].cells[1:]:
        caption = caption.merge(cell)
    _set_text(
        table.rows[0].cells[0],
        CAPTION,
        font="TisaPro",
        size=9,
        alignment=WD_ALIGN_PARAGRAPH.CENTER,
        after=7,
    )
    _set_margins(table.rows[0].cells[0], top=0, start=0, bottom=70, end=0)

    header_row = table.rows[1]
    _repeat_header(header_row)
    for index, header in enumerate(HEADERS):
        alignment = WD_ALIGN_PARAGRAPH.RIGHT if index == 2 else WD_ALIGN_PARAGRAPH.LEFT
        _set_text(
            header_row.cells[index],
            header,
            font="Tisa Sans Pro Med",
            size=10,
            alignment=alignment,
            after=3,
        )
        _set_borders(
            header_row.cells[index],
            top={"val": "nil"},
            left={"val": "nil"},
            bottom={"val": "single", "sz": "12", "space": "0", "color": "000000"},
            right={"val": "nil"},
        )
        _set_margins(header_row.cells[index], top=25, start=60, bottom=75, end=60)

    data_rows = [row for row in rows if row is not None and row is not layer_break]
    final_row = data_rows[-1]
    for table_row, values in zip(table.rows[2:], rows):
        if values is None or values is layer_break:
            merged = table_row.cells[0]
            for cell in table_row.cells[1:]:
                merged = merged.merge(cell)
            _set_text(
                table_row.cells[0],
                "",
                font="TisaPro-Light",
                size=1,
                alignment=WD_ALIGN_PARAGRAPH.LEFT,
            )
            _set_margins(table_row.cells[0], top=0, start=0, bottom=0, end=0)
            table_row.height = Pt(7 if values is layer_break else 5)
            table_row.height_rule = WD_ROW_HEIGHT_RULE.EXACTLY
            continue

        layer, measure, count = map(str, values)
        measure, indent, muted = _measure_style(measure)
        is_first = values is data_rows[0]
        is_final = values is final_row
        font = "TisaPro" if layer else "TisaPro-Light"
        for index, value in enumerate((layer, measure, count)):
            alignment = WD_ALIGN_PARAGRAPH.RIGHT if index == 2 else WD_ALIGN_PARAGRAPH.LEFT
            _set_text(
                table_row.cells[index],
                value,
                font=font,
                size=9,
                alignment=alignment,
                before=5 if is_first else 0,
                after=1,
            )
            paragraph = table_row.cells[index].paragraphs[0]
            if index == 1 and indent:
                paragraph.paragraph_format.left_indent = Pt(indent)
            if muted:
                paragraph.runs[0].font.color.rgb = RGBColor(0x77, 0x77, 0x77)
            _set_borders(
                table_row.cells[index],
                top={"val": "nil"},
                left={"val": "nil"},
                bottom={"val": "nil"},
                right={"val": "nil"},
            )
        if layer and not is_final:
            for cell in table_row.cells:
                cell.paragraphs[0].paragraph_format.keep_with_next = True

    closing_row = table.rows[-1]
    for cell in closing_row.cells:
        _set_text(
            cell,
            "",
            font="TisaPro-Light",
            size=1,
            alignment=WD_ALIGN_PARAGRAPH.LEFT,
        )
        _set_margins(cell, top=0, start=0, bottom=0, end=0)
        _set_borders(
            cell,
            top={"val": "nil"},
            left={"val": "nil"},
            bottom={"val": "single", "sz": "12", "space": "0", "color": "000000"},
            right={"val": "nil"},
        )
    closing_row.height = Pt(7)
    closing_row.height_rule = WD_ROW_HEIGHT_RULE.EXACTLY

    document.core_properties.title = CAPTION.removeprefix("Table 3. ")
    document.save(output_path)
    _add_font_metadata(output_path)